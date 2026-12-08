//go:build integration

package store_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/wake"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	pgbouncerImage    = "edoburu/pgbouncer:v1.24.1-p1"
	pgbouncerRole     = "pgb_probe"
	pgbouncerPassword = "pgb-probe-password"
)

// pgbouncerEndpoint starts a transaction-mode PgBouncer in front of a database of
// its own and returns that database and the URL that reaches it through the
// pooler as the probe role. The pooler tracks protocol-level prepared statements
// (PgBouncer 1.21 or newer with max_prepared_statements), which is the mode the
// server supports behind a pooler. poolSize is the number of server connections
// the pooler may open. The database has its own container so the pooler can reach it
// by container address.
func pgbouncerEndpoint(t *testing.T, poolSize int) (*testutil.TestDB, string) {
	t.Helper()
	ctx := context.Background()

	upstreamDB, err := testutil.SetupFreshTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { upstreamDB.Cleanup(context.Background()) })
	upstreamIP, err := upstreamDB.Container.ContainerIP(ctx)
	require.NoError(t, err)

	upstream, err := url.Parse(upstreamDB.ConnStr)
	require.NoError(t, err)
	dbName := strings.TrimPrefix(upstream.Path, "/")

	_, err = upstreamDB.Pool.Exec(ctx, fmt.Sprintf(`CREATE ROLE %[1]s LOGIN BYPASSRLS PASSWORD '%[2]s'`, pgbouncerRole, pgbouncerPassword))
	require.NoError(t, err)
	for _, stmt := range []string{
		fmt.Sprintf(`GRANT CONNECT ON DATABASE %s TO %s`, dbName, pgbouncerRole),
		fmt.Sprintf(`GRANT ALL ON SCHEMA public TO %s`, pgbouncerRole),
		fmt.Sprintf(`GRANT ALL ON ALL TABLES IN SCHEMA public TO %s`, pgbouncerRole),
		fmt.Sprintf(`GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO %s`, pgbouncerRole),
		fmt.Sprintf(`GRANT ALL ON ALL FUNCTIONS IN SCHEMA public TO %s`, pgbouncerRole),
	} {
		_, err = upstreamDB.Pool.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	ini := fmt.Sprintf(`[databases]
* = host=%s port=5432

[pgbouncer]
listen_addr = 0.0.0.0
listen_port = 6432
auth_type = plain
auth_file = /etc/pgbouncer/userlist.txt
pool_mode = transaction
default_pool_size = %d
max_client_conn = 500
max_prepared_statements = 200
ignore_startup_parameters = extra_float_digits
admin_users = %s
`, upstreamIP, poolSize, pgbouncerRole)
	userlist := fmt.Sprintf("\"%s\" \"%s\"\n", pgbouncerRole, pgbouncerPassword)

	pooler, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        pgbouncerImage,
			ExposedPorts: []string{"6432/tcp"},
			Files: []testcontainers.ContainerFile{
				{Reader: strings.NewReader(ini), ContainerFilePath: "/etc/pgbouncer/pgbouncer.ini", FileMode: 0o644},
				{Reader: strings.NewReader(userlist), ContainerFilePath: "/etc/pgbouncer/userlist.txt", FileMode: 0o644},
			},
			WaitingFor: wait.ForListeningPort("6432/tcp").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pooler.Terminate(context.Background()) })

	host, err := pooler.Host(ctx)
	require.NoError(t, err)
	port, err := pooler.MappedPort(ctx, "6432/tcp")
	require.NoError(t, err)

	pooled := fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable", pgbouncerRole, pgbouncerPassword, net.JoinHostPort(host, port.Port()), dbName)
	// The pooler listens before it can reach the database behind it.
	require.NoError(t, testutil.WaitForPostgres(ctx, pooled))
	return upstreamDB, pooled
}

// pgbouncerServerConfig is the server configuration pointed at the pooler.
func pgbouncerServerConfig(t *testing.T, databaseURL string) *config.Config {
	t.Helper()
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("ENCRYPTION_KEY", "0123456789abcdef0123456789abcdef")
	t.Setenv("DATABASE_DIRECT_URL", databaseURL)
	t.Setenv("STRAIT_ENV", "development")
	t.Setenv("INTERNAL_SECRET", "test-secret-value")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	t.Setenv("DB_PGBOUNCER_MODE", "true")
	t.Setenv("DB_PGBOUNCER_PREPARED_STATEMENTS", "true")
	t.Setenv("DB_MAX_CONNS", "20")
	t.Setenv("DB_MIN_CONNS", "0")
	cfg, err := config.Load()
	require.NoError(t, err)
	return cfg
}

func pgbouncerPool(t *testing.T, cfg *config.Config) *pgxpool.Pool {
	t.Helper()
	poolConfig, err := store.NewPoolConfig(cfg)
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// wakingPgbouncerPool is a pooled server pool that sends the wakes its commits
// owe.
func wakingPgbouncerPool(t *testing.T, cfg *config.Config) *pgxpool.Pool {
	t.Helper()
	poolConfig, err := store.NewPoolConfig(cfg)
	require.NoError(t, err)
	waker := wake.New(slog.New(slog.DiscardHandler))
	waker.Instrument(poolConfig)
	pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	var wg conc.WaitGroup
	wg.Go(func() { waker.Run(ctx, pool) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		pool.Close()
	})
	return pool
}

func TestDB074StoreThroughTransactionModePooler(t *testing.T) {
	ctx := context.Background()
	upstreamDB, endpoint := pgbouncerEndpoint(t, 2)
	cfg := pgbouncerServerConfig(t, endpoint)
	pool := pgbouncerPool(t, cfg)
	q := store.New(pool)

	t.Run("DB-074 many concurrent clients share two server connections and every store query passes", func(t *testing.T) {
		const clients = 24
		var wg sync.WaitGroup
		errs := make(chan error, clients)
		projectIDs := make([]string, clients)
		for i := range projectIDs {
			projectIDs[i] = testutil.ID(fmt.Sprintf("project-db074-%d", i))
		}
		for i := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				projectID := projectIDs[i]
				job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
				if err := q.CreateJob(ctx, job); err != nil {
					errs <- fmt.Errorf("create job: %w", err)
					return
				}
				got, err := q.GetJob(ctx, job.ID)
				if err != nil || got == nil || got.ID != job.ID {
					errs <- fmt.Errorf("get job: got %v: %w", got, err)
					return
				}
				err = q.WithTxQueries(ctx, func(txQ *store.Queries) error {
					if _, err := txQ.GetJob(ctx, job.ID); err != nil {
						return err
					}
					_, err := txQ.BatchUpdateJobsEnabled(ctx, scopedProject(projectID), []string{job.ID}, false)
					return err
				})
				if err != nil {
					errs <- fmt.Errorf("transaction: %w", err)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		var jobs int
		require.NoError(t, upstreamDB.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE project_id = ANY($1) AND enabled = false`, projectIDs).Scan(&jobs))
		assert.Equal(t, clients, jobs)
	})

	t.Run("DB-074 the pooler never saw more than its pool size of server connections", func(t *testing.T) {
		var serverConns int
		require.NoError(t, upstreamDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE usename = $1 AND state IS NOT NULL`, pgbouncerRole).Scan(&serverConns))
		assert.LessOrEqual(t, serverConns, 2)
	})
}

func TestDB075TimeoutsThroughTransactionModePooler(t *testing.T) {
	ctx := context.Background()
	upstreamDB, endpoint := pgbouncerEndpoint(t, 1)
	cfg := pgbouncerServerConfig(t, endpoint)
	cfg.DBStatementTimeout = 400 * time.Millisecond
	cfg.DBLockTimeout = 300 * time.Millisecond
	cfg.DBIdleInTransactionTimeout = 30 * time.Second

	t.Run("DB-075 a role without timeouts is reported, because the pooler drops the startup parameters", func(t *testing.T) {
		pool := pgbouncerPool(t, cfg)

		err := store.CheckPoolTimeouts(ctx, pool, cfg)

		require.ErrorIs(t, err, store.ErrPoolTimeoutsNotApplied)
		assert.Contains(t, err.Error(), "statement_timeout")
		assert.Contains(t, err.Error(), "lock_timeout")
	})

	t.Run("DB-075 the role setting carries the timeouts to every pooled connection", func(t *testing.T) {
		_, err := upstreamDB.Pool.Exec(ctx, fmt.Sprintf(`ALTER ROLE %s SET statement_timeout = '400ms'`, pgbouncerRole))
		require.NoError(t, err)
		_, err = upstreamDB.Pool.Exec(ctx, fmt.Sprintf(`ALTER ROLE %s SET lock_timeout = '300ms'`, pgbouncerRole))
		require.NoError(t, err)
		_, err = upstreamDB.Pool.Exec(ctx, fmt.Sprintf(`ALTER ROLE %s SET idle_in_transaction_session_timeout = '30s'`, pgbouncerRole))
		require.NoError(t, err)
		// A role setting reaches new server connections only, so the pooler's existing
		// connection to the database is closed and it opens a fresh one, as RECONNECT does.
		_, err = upstreamDB.Pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1`, pgbouncerRole)
		require.NoError(t, err)
		pool := pgbouncerPool(t, cfg)

		require.Eventually(t, func() bool { return store.CheckPoolTimeouts(ctx, pool, cfg) == nil },
			15*time.Second, 100*time.Millisecond, "the pooler never opened a connection that carries the role settings")

		for range 5 {
			started := time.Now()
			_, err := pool.Exec(ctx, `SELECT pg_sleep(10)`)
			require.Error(t, err)
			require.ErrorIs(t, store.ClassifyDBError(err), store.ErrStatementTimeout)
			assert.Less(t, time.Since(started), 5*time.Second)
		}
	})

	t.Run("DB-075 SET LOCAL applies for one transaction and does not leak to the next client", func(t *testing.T) {
		pool := pgbouncerPool(t, cfg)

		err := store.WithTx(ctx, pool, func(q *store.Queries) error { return nil })
		require.NoError(t, err)

		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `SET LOCAL statement_timeout = '150ms'`)
		require.NoError(t, err)
		var inTx string
		require.NoError(t, tx.QueryRow(ctx, `SHOW statement_timeout`).Scan(&inTx))
		assert.Equal(t, "150ms", inTx)
		_, err = tx.Exec(ctx, `SELECT pg_sleep(5)`)
		require.ErrorIs(t, store.ClassifyDBError(err), store.ErrStatementTimeout)
		require.NoError(t, tx.Rollback(ctx))

		var after string
		require.NoError(t, pool.QueryRow(ctx, `SHOW statement_timeout`).Scan(&after))
		assert.Equal(t, "400ms", after, "the next client sees the role default again")
	})

	t.Run("DB-075 a session-level SET leaks to other clients of the same server connection, so the server never issues one", func(t *testing.T) {
		pool := pgbouncerPool(t, cfg)
		_, err := pool.Exec(ctx, `SET statement_timeout = '123ms'`)
		require.NoError(t, err)

		var seenByNextClient string
		require.NoError(t, pool.QueryRow(ctx, `SHOW statement_timeout`).Scan(&seenByNextClient))
		assert.Equal(t, "123ms", seenByNextClient, "the single pooled server connection kept the session setting")

		other := pgbouncerPool(t, cfg)
		var seenByOtherPool string
		require.NoError(t, other.QueryRow(ctx, `SHOW statement_timeout`).Scan(&seenByOtherPool))
		assert.Equal(t, "123ms", seenByOtherPool, "a different client pool on the same pooler inherits it too")

		_, err = pool.Exec(ctx, `RESET statement_timeout`)
		require.NoError(t, err)
	})

	t.Run("DB-075 the pool configuration issues no session SET and sends no startup timeouts in pooler mode", func(t *testing.T) {
		cfg.DBTransactionTimeout = 5 * time.Second
		poolConfig, err := store.NewPoolConfig(cfg)
		require.NoError(t, err)

		assert.Nil(t, poolConfig.AfterConnect, "an AfterConnect SET would stick to a shared server connection")
		for _, name := range []string{"statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout"} {
			assert.NotContains(t, poolConfig.ConnConfig.RuntimeParams, name)
		}
	})
}

// The relay listens on its own direct session while writers use the pooler. The
// writer's node learns from a notice, which the pooler forwards, that its commit
// owes a wake, and sends it through the pooler.
func TestPgBouncerOutboxNotifyReachesTheListener(t *testing.T) {
	t.Run("EVT-023 EVT-024 a pooled writer wakes a direct listener", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		upstreamDB, endpoint := pgbouncerEndpoint(t, 2)
		cfg := pgbouncerServerConfig(t, endpoint)
		pooled := wakingPgbouncerPool(t, cfg)

		direct, err := upstreamDB.Pool.Acquire(ctx)
		require.NoError(t, err)
		defer direct.Release()
		_, err = direct.Exec(ctx, `LISTEN strait_outbox`)
		require.NoError(t, err)
		defer func() { _, _ = direct.Exec(context.Background(), `UNLISTEN *`) }()

		_, err = pooled.Exec(ctx, `
			INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
			VALUES ($1, 'run.state_changed', 'run', 'pooled', '{}')`, testutil.ID("outbox-pooled"))
		require.NoError(t, err)

		notification, err := direct.Conn().WaitForNotification(ctx)
		require.NoError(t, err)
		assert.Equal(t, "strait_outbox", notification.Channel)
	})
}
