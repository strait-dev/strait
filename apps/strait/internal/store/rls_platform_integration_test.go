//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"

	"strait/internal/store"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A session of the application role reaches tenant rows only by naming a
// project, or by asking for the platform scope and naming none. The checks run
// on a connection that already served a scoped transaction, which is what a
// pooled connection looks like: PostgreSQL then reports the setting as the
// empty string rather than unset.
func TestUnscopedAppSessionReachesNoTenantRow(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	tables := make([]string, 0, len(rlsSeeds))
	for _, seed := range rlsSeeds {
		tables = append(tables, seed.Table)
	}
	_, err := testDB.Pool.Exec(ctx, "TRUNCATE "+strings.Join(tables, ", ")+" CASCADE")
	require.NoError(t, err)
	projA := uuid.Must(uuid.NewV7()).String()
	projB := uuid.Must(uuid.NewV7()).String()
	seedRLSProject(t, ctx, projA)
	seedRLSProject(t, ctx, projB)

	conn := reusedAppConn(t, ctx, projA)

	// visible counts the rows of each table in a transaction that has applied
	// settings, given as name and value pairs.
	visible := func(t *testing.T, table string, settings ...string) int {
		t.Helper()
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		for i := 0; i+1 < len(settings); i += 2 {
			_, err = tx.Exec(ctx, "SELECT set_config($1, $2, true)", settings[i], settings[i+1])
			require.NoError(t, err)
		}
		var n int
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n))
		return n
	}
	const project, platform = "app.current_project_id", "app.platform_scope"

	for _, table := range tables {
		t.Run("DB-025 "+table, func(t *testing.T) {
			assert.Zero(t, visible(t, table), "no setting at all")
			assert.Zero(t, visible(t, table, project, ""), "an empty project")
			assert.Zero(t, visible(t, table, platform, "off"), "platform scope off")
			assert.Equal(t, 2, visible(t, table, platform, "on"), "platform scope")
			assert.Equal(t, 1, visible(t, table, platform, "on", project, projA), "naming a project narrows the platform scope")
			assert.Zero(t, visible(t, table, platform, "on", project, "not-a-uuid"), "platform scope with a malformed project")
		})
	}

	t.Run("DB-025 an unscoped session writes no event", func(t *testing.T) {
		_, err := conn.Exec(ctx, `
			INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
			VALUES ($1, 'run.created', 'run', 'unscoped', '{}')`, projA)
		require.ErrorContains(t, err, "row-level security")
	})

	t.Run("DB-025 an unscoped session trims no record", func(t *testing.T) {
		_, err := conn.Exec(ctx, "SELECT record_trim($1, 1)", projA)
		require.ErrorContains(t, err, "outside the transaction scope")
	})

	t.Run("DB-025 every tenant policy states the same rule", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT tablename || ': ' || COALESCE(qual, '') || ' / ' || COALESCE(with_check, '')
			FROM pg_policies
			WHERE schemaname = 'public'
			  AND (COALESCE(qual, '') || COALESCE(with_check, '') NOT LIKE '%rls_platform()%'
			       OR COALESCE(qual, '') || COALESCE(with_check, '') LIKE '%app.current_project_id%')
			ORDER BY 1`)
		require.NoError(t, err)
		broken, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		assert.Empty(t, broken, "a policy must compare rls_project_id() or call rls_platform(), and read no setting itself")
	})
}

// reusedAppConn returns a connection of the application role that has already
// run, and committed, a transaction scoped to projectID.
func reusedAppConn(t *testing.T, ctx context.Context, projectID string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(ctx, testDB.Pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.WithoutCancel(ctx)) })
	_, err = conn.Exec(ctx, "SET ROLE strait_app")
	require.NoError(t, err)
	require.NoError(t, pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "SELECT set_config('app.current_project_id', $1, true)", projectID)
		return err
	}))
	return conn
}

// A statement made on the pool itself, outside any transaction of the caller,
// runs under the project its context names, and leaves the connection without it.
// The pools hold one connection each, so every statement reuses it.
func TestScopedPoolRunsStatementsUnderTheContextScope(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	_, err := testDB.Pool.Exec(ctx, "TRUNCATE jobs CASCADE")
	require.NoError(t, err)
	projA := uuid.Must(uuid.NewV7()).String()
	projB := uuid.Must(uuid.NewV7()).String()
	seedRLSProject(t, ctx, projA)
	seedRLSProject(t, ctx, projB)

	const jobProjects = "SELECT project_id::text FROM jobs ORDER BY 1"
	const jobCount = "SELECT count(*) FROM jobs"

	platformSessions := map[string]string{"app.platform_scope": "on"}
	one := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil)

	for _, mode := range []struct {
		name string
		pool *store.ScopedPool
	}{
		{name: "prepared statements", pool: store.NewScopedPool(
			appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil),
			appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, platformSessions), true)},
		{name: "transaction pooler protocol", pool: store.NewScopedPool(
			appRolePool(t, ctx, pgx.QueryExecModeSimpleProtocol, nil),
			appRolePool(t, ctx, pgx.QueryExecModeSimpleProtocol, platformSessions), true)},
		{name: "one pool for every path", pool: store.NewScopedPool(one, one, false)},
	} {
		pool := mode.pool
		asA := store.ProjectScopedContext(ctx, projA)
		count := func(t *testing.T, ctx context.Context) int {
			t.Helper()
			var n int
			require.NoError(t, pool.QueryRow(ctx, jobCount).Scan(&n))
			return n
		}

		t.Run("DB-025 the last scope named wins with "+mode.name, func(t *testing.T) {
			platform := store.PlatformContext(ctx, store.PlatformScheduler)
			assert.Zero(t, count(t, ctx))
			assert.Equal(t, 1, count(t, asA))
			assert.Equal(t, 2, count(t, platform))
			assert.Equal(t, 1, count(t, store.ProjectScopedContext(platform, projA)))
			assert.Equal(t, 2, count(t, store.PlatformContext(asA, store.PlatformScheduler)))
			assert.Zero(t, count(t, store.ProjectScopedContext(platform, "")))
			assert.Zero(t, count(t, ctx), "the connection keeps no scope")
		})

		t.Run("DB-025 every way to run a statement is scoped with "+mode.name, func(t *testing.T) {
			rows, err := pool.Query(asA, jobProjects)
			require.NoError(t, err)
			got, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			assert.Equal(t, []string{projA}, got)

			tag, err := pool.Exec(asA, "UPDATE jobs SET name = name")
			require.NoError(t, err)
			assert.EqualValues(t, 1, tag.RowsAffected())

			var batch pgx.Batch
			batch.Queue(jobCount)
			batch.Queue(jobProjects)
			results := pool.SendBatch(asA, &batch)
			var n int
			var only string
			require.NoError(t, results.QueryRow().Scan(&n))
			require.NoError(t, results.QueryRow().Scan(&only))
			require.NoError(t, results.Close())
			assert.Equal(t, 1, n)
			assert.Equal(t, projA, only)
			assert.Equal(t, 2, batch.Len(), "the caller's batch is not changed")

			for _, opts := range []pgx.TxOptions{{}, {IsoLevel: pgx.RepeatableRead}} {
				tx, err := pool.BeginTx(asA, opts)
				require.NoError(t, err)
				require.NoError(t, tx.QueryRow(asA, jobCount).Scan(&n))
				assert.Equal(t, 1, n, "transaction with %+v", opts)
				require.NoError(t, tx.Rollback(ctx))
			}
			assert.Zero(t, count(t, ctx), "the connection keeps no scope")
		})

		t.Run("DB-025 a transaction begun with no scope knows it names no project with "+mode.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			project, known := store.TxProject(tx)
			assert.True(t, known)
			assert.Empty(t, project)
			var session string
			require.NoError(t, tx.QueryRow(ctx, "SELECT COALESCE(current_setting('app.current_project_id', true), '')").Scan(&session))
			assert.Empty(t, session, "what the transaction knows is what the session names")
		})

		t.Run("DB-025 a scoped statement cannot write another project with "+mode.name, func(t *testing.T) {
			_, err := pool.Exec(asA, "UPDATE jobs SET project_id = $1", projB)
			require.ErrorContains(t, err, "row-level security")
			rows, err := pool.Query(asA, "UPDATE jobs SET project_id = $1 RETURNING id", projB)
			if err == nil {
				_, err = pgx.CollectRows(rows, pgx.RowTo[string])
			}
			require.ErrorContains(t, err, "row-level security")
			var n int
			require.NoError(t, testDB.Pool.QueryRow(ctx, jobCount+" WHERE project_id = $1", projB).Scan(&n))
			assert.Equal(t, 1, n)
		})

		t.Run("DB-025 a scoped statement reports its errors with "+mode.name, func(t *testing.T) {
			var id string
			err := pool.QueryRow(asA, "SELECT id::text FROM jobs WHERE project_id = $1", projB).Scan(&id)
			require.ErrorIs(t, err, pgx.ErrNoRows)
			_, err = pool.Exec(asA, "SELECT no_such_column FROM jobs")
			require.ErrorContains(t, err, "no_such_column")
			require.Error(t, pool.QueryRow(asA, "SELECT no_such_column FROM jobs").Scan(&id))
			assert.Equal(t, 1, count(t, asA), "the pool is still usable")
		})

		t.Run("DB-025 a project name is passed as data with "+mode.name, func(t *testing.T) {
			odd := `x'); DROP TABLE jobs; --\`
			oddCtx := store.ProjectScopedContext(ctx, odd)
			tx, err := pool.Begin(oddCtx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			var got string
			require.NoError(t, tx.QueryRow(oddCtx, "SELECT current_setting('app.current_project_id')").Scan(&got))
			assert.Equal(t, odd, got)
		})
	}
}

// Startup refuses a pool whose sessions do not have the scope of its class.
func TestCheckPoolScope(t *testing.T) {
	ctx := context.Background()
	app := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil)
	platform := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, map[string]string{"app.platform_scope": "on"})

	for _, tc := range []struct {
		name  string
		class store.PoolClass
		pool  *pgxpool.Pool
		err   string
	}{
		{name: "DB-025 dispatch with the scope", class: store.PoolDispatch, pool: platform},
		{name: "DB-025 background with the scope", class: store.PoolBackground, pool: platform},
		{name: "DB-025 api without it", class: store.PoolAPI, pool: app},
		{name: "DB-025 background without it", class: store.PoolBackground, pool: app, err: "background sessions do not have"},
		{name: "DB-025 api with it", class: store.PoolAPI, pool: platform, err: "api sessions have"},
		{name: "DB-025 a shared pool with it", class: store.PoolShared, pool: platform, err: "shared sessions have"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := store.CheckPoolScope(ctx, tc.class, tc.pool)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, store.ErrPlatformScope)
			assert.ErrorContains(t, err, tc.err)
		})
	}
}

// appRolePool returns a one connection pool of the application role, with the
// given session settings.
func appRolePool(t *testing.T, ctx context.Context, mode pgx.QueryExecMode, settings map[string]string) *pgxpool.Pool {
	t.Helper()
	cfg := testDB.Pool.Config()
	cfg.MaxConns, cfg.MinConns = 1, 0
	cfg.ConnConfig.DefaultQueryExecMode = mode
	for name, value := range settings {
		cfg.ConnConfig.RuntimeParams[name] = value
	}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}
