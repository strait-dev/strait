//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// requestTxProjects creates two projects with a job each.
func requestTxProjects(t *testing.T, ctx context.Context) (projects, jobs [2]string) {
	t.Helper()
	setup := store.New(testDB.Pool)
	for i := range projects {
		projects[i] = testutil.ID("request-tx-" + string(rune('a'+i)) + t.Name())
		require.NoError(t, setup.CreateProject(ctx, &domain.Project{ID: projects[i], OrgID: "org-request-tx", Name: projects[i]}))
		jobs[i] = testutil.MustCreateJob(t, ctx, setup, &testutil.JobOpts{ProjectID: &projects[i]}).ID
	}
	return projects, jobs
}

// The project of a request is named in the round trip of its first statement, on a connection
// another project's request used before.
func TestRequestTx_Isolation(t *testing.T) {
	ctx := t.Context()
	projects, jobs := requestTxProjects(t, ctx)

	for _, mode := range []struct {
		name string
		mode pgx.QueryExecMode
	}{
		{"prepared statements", pgx.QueryExecModeCacheStatement},
		{"transaction pooler protocol", pgx.QueryExecModeCacheDescribe},
	} {
		t.Run("DB-130 a pipelined request never sees or writes another project's rows, "+mode.name, func(t *testing.T) {
			pool := appRolePool(t, ctx, mode.mode, nil)
			for _, db := range []store.TxBeginner{pool, store.NewScopedPool(pool, pool, false)} {
				for mine, other := range []int{1, 0} {
					tx, err := store.BeginRequestTx(ctx, db, projects[mine])
					require.NoError(t, err)
					visible := func(q store.DBTX) []string {
						rows, err := q.Query(ctx, "SELECT id::text FROM jobs WHERE id = ANY($1::uuid[])", jobs[:])
						require.NoError(t, err)
						ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
						require.NoError(t, err)
						return ids
					}
					assert.Equal(t, []string{jobs[mine]}, visible(tx), "the first statement")

					savepoint, err := tx.Begin(ctx)
					require.NoError(t, err)
					assert.Equal(t, []string{jobs[mine]}, visible(savepoint), "the first statement of a savepoint")
					_, err = savepoint.Exec(ctx, "UPDATE jobs SET name = name || 'x' WHERE id = $1::uuid", jobs[other])
					require.NoError(t, err)
					_, err = savepoint.Exec(ctx, "SELECT set_config('app.current_project_id', $1, true)", projects[other])
					require.NoError(t, err)
					require.NoError(t, savepoint.Rollback(ctx))
					assert.Equal(t, []string{jobs[mine]}, visible(tx), "after a savepoint that named the other project rolled back")
					named, known := store.TxProject(tx)
					assert.True(t, known)
					assert.Equal(t, projects[mine], named)

					require.NoError(t, store.Defer(ctx, tx, store.Deferred{
						SQL:  "INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1::uuid, 1)",
						Args: []any{projects[other]},
					}))
					assert.ErrorContains(t, tx.Commit(ctx), "row-level security", "a kept write for another project")
				}
				var leaked int
				require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE id = ANY($1::uuid[])", jobs[:]).Scan(&leaked))
				assert.Zero(t, leaked, "the project ends with the transaction")
			}
		})
	}
}

// What a request keeps back runs in order and commits or goes with the rest of its transaction.
func TestRequestTx_KeptStatements(t *testing.T) {
	ctx := t.Context()
	trips := &testutil.RoundTrips{}
	cfg := testDB.Pool.Config()
	cfg.MaxConns, cfg.MinConns = 1, 0
	cfg.ConnConfig.Tracer = trips
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = testDB.Pool.Exec(ctx, "CREATE UNLOGGED TABLE IF NOT EXISTS request_tx_probe (n int PRIMARY KEY)")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Pool.Exec(context.Background(), "DROP TABLE IF EXISTS request_tx_probe") })
	projectID := testutil.ID("request-tx-kept")

	begin := func(t *testing.T) pgx.Tx {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, "TRUNCATE request_tx_probe")
		require.NoError(t, err)
		tx, err := store.BeginRequestTx(ctx, pool, projectID)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		return tx
	}
	insert := func(n int) store.Deferred {
		return store.Deferred{SQL: "INSERT INTO request_tx_probe (n) VALUES ($1)", Args: []any{n}}
	}
	stored := func(t *testing.T) []int {
		t.Helper()
		rows, err := testDB.Pool.Query(ctx, "SELECT n FROM request_tx_probe ORDER BY n")
		require.NoError(t, err)
		ns, err := pgx.CollectRows(rows, pgx.RowTo[int])
		require.NoError(t, err)
		return ns
	}
	// usable checks that the one connection of the pool went back in working order.
	usable := func(t *testing.T) {
		t.Helper()
		var one int
		require.NoError(t, pool.QueryRow(ctx, "SELECT 1").Scan(&one))
	}

	t.Run("DB-131 kept statements travel with the next answer and with the commit", func(t *testing.T) {
		tx := begin(t)
		trips.Reset()
		savepoint, err := tx.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, store.Defer(ctx, savepoint, insert(1)))
		var seen int
		require.NoError(t, savepoint.QueryRow(ctx, "SELECT count(*) FROM request_tx_probe").Scan(&seen))
		assert.Equal(t, 1, seen, "a statement sees the ones kept before it")
		require.NoError(t, savepoint.Commit(ctx))
		require.NoError(t, store.Defer(ctx, tx, insert(2)))
		require.NoError(t, tx.Commit(ctx))

		assert.Equal(t, int64(2), trips.Count())
		assert.Equal(t, []int{1, 2}, stored(t))
		require.ErrorIs(t, tx.Commit(ctx), pgx.ErrTxClosed)
		require.ErrorIs(t, tx.Rollback(ctx), pgx.ErrTxClosed)
		usable(t)
	})

	t.Run("DB-132 a request that sends no statement makes no round trip", func(t *testing.T) {
		for _, end := range []func(pgx.Tx) error{
			func(tx pgx.Tx) error { return tx.Commit(ctx) },
			func(tx pgx.Tx) error { return tx.Rollback(ctx) },
		} {
			tx := begin(t)
			trips.Reset()
			savepoint, err := tx.Begin(ctx)
			require.NoError(t, err)
			require.NoError(t, savepoint.Commit(ctx))
			require.NoError(t, end(tx))
			assert.Zero(t, trips.Count())
		}
		usable(t)
	})

	t.Run("DB-133 a kept statement that fails fails the commit and stores nothing", func(t *testing.T) {
		refused := errors.New("refused")
		for name, kept := range map[string]store.Deferred{
			"error":           insert(1),
			"too few rows":    {SQL: "DELETE FROM request_tx_probe WHERE n = 99", Rows: 1},
			"not a statement": {SQL: "SELECT nothing FROM request_tx_missing"},
			"bad argument":    {SQL: "INSERT INTO request_tx_probe (n) VALUES ($1)", Args: []any{struct{}{}}},
		} {
			t.Run(name, func(t *testing.T) {
				tx := begin(t)
				_, err := tx.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES (1)")
				require.NoError(t, err)
				kept.Failed = func(err error) error { return errors.Join(refused, err) }
				require.NoError(t, store.Defer(ctx, tx, kept))

				require.ErrorIs(t, tx.Commit(ctx), refused)
				assert.Empty(t, stored(t))
				usable(t)
			})
		}
	})

	t.Run("DB-134 after a lost statement nothing runs outside the transaction", func(t *testing.T) {
		for name, first := range map[string]func(pgx.Tx) error{
			"the first statement cannot be prepared": func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "INSERT INTO request_tx_missing (n) VALUES ($1)", 1)
				return err
			},
			"an argument cannot be sent": func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES ($1)", struct{}{})
				return err
			},
			"a kept statement affects no row": func(tx pgx.Tx) error {
				require.NoError(t, store.Defer(ctx, tx, store.Deferred{SQL: "DELETE FROM request_tx_probe WHERE n = 99", Rows: 1}))
				_, err := tx.Exec(ctx, "SELECT 1")
				return err
			},
		} {
			t.Run(name, func(t *testing.T) {
				tx := begin(t)
				require.Error(t, first(tx))

				_, err := tx.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES ($1)", 2)
				require.Error(t, err)
				require.Error(t, store.Defer(ctx, tx, insert(3)), "a statement kept after it")
				require.Error(t, tx.Commit(ctx))
				assert.Empty(t, stored(t))
				usable(t)
			})
		}
	})

	t.Run("DB-135 a savepoint takes back what was sent and what was kept since", func(t *testing.T) {
		tx := begin(t)
		require.NoError(t, store.Defer(ctx, tx, insert(1)))

		unsent, err := tx.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, store.Defer(ctx, unsent, insert(2)))
		require.NoError(t, unsent.Rollback(ctx))

		sent, err := tx.Begin(ctx)
		require.NoError(t, err)
		_, err = sent.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES (3)")
		require.NoError(t, err)
		inner, err := sent.Begin(ctx)
		require.NoError(t, err)
		_, err = inner.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES (3)")
		require.Error(t, err, "a duplicate fails the inner savepoint")
		require.NoError(t, inner.Rollback(ctx))
		require.NoError(t, store.Defer(ctx, sent, insert(4)))
		require.NoError(t, sent.Rollback(ctx))
		require.ErrorIs(t, inner.Rollback(ctx), pgx.ErrTxClosed)

		again, err := tx.Begin(ctx)
		require.NoError(t, err)
		_, err = again.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES (5)")
		require.NoError(t, err)
		require.NoError(t, again.Commit(ctx))
		require.NoError(t, tx.Commit(ctx))

		assert.Equal(t, []int{1, 5}, stored(t))
		usable(t)
	})

	t.Run("DB-136 a request that ends early gives back a clean connection", func(t *testing.T) {
		tx := begin(t)
		_, err := tx.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES (1)")
		require.NoError(t, err)
		require.NoError(t, store.Defer(ctx, tx, insert(2)))
		require.NoError(t, tx.Rollback(ctx))
		assert.Empty(t, stored(t))

		gone, cancel := context.WithCancel(ctx)
		tx = begin(t)
		_, err = tx.Exec(ctx, "INSERT INTO request_tx_probe (n) VALUES (1)")
		require.NoError(t, err)
		cancel()
		require.Error(t, tx.Commit(gone))
		assert.Empty(t, stored(t))
		usable(t)
	})
}

// A request waits for its body and its caches with its transaction begun, so the transaction takes a connection
// only when there is a statement to send, and a pool with none to give refuses the whole request.
func TestRequestTx_ConnectionIsTakenByTheFirstStatement(t *testing.T) {
	ctx := t.Context()
	cfg := testDB.Pool.Config()
	cfg.MaxConns, cfg.MinConns = 1, 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	projectID := testutil.ID("request-tx-lazy")
	begin := func(t *testing.T, opts store.RequestTxOptions) pgx.Tx {
		t.Helper()
		tx, err := store.BeginRequestTxWith(ctx, pool, projectID, opts)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		return tx
	}

	t.Run("DB-173 more requests than connections are open at once and each sends in turn", func(t *testing.T) {
		var open []pgx.Tx
		for range 3 {
			open = append(open, begin(t, store.RequestTxOptions{}))
		}
		assert.Zero(t, pool.Stat().AcquiredConns())
		for _, tx := range open {
			var named string
			require.NoError(t, tx.QueryRow(ctx, "SELECT current_setting('app.current_project_id')").Scan(&named))
			assert.Equal(t, projectID, named)
			assert.Equal(t, int32(1), pool.Stat().AcquiredConns())
			require.NoError(t, tx.Commit(ctx))
			assert.Zero(t, pool.Stat().AcquiredConns())
		}
	})

	t.Run("DB-173 the place of a request is left after its connection went back", func(t *testing.T) {
		asked, held := 0, []int32(nil)
		tx := begin(t, store.RequestTxOptions{Admit: func(context.Context) (func(), error) {
			asked++
			return func() { held = append(held, pool.Stat().AcquiredConns()) }, nil
		}})
		assert.Zero(t, asked)
		for range 2 {
			_, err := tx.Exec(ctx, "SELECT 1")
			require.NoError(t, err)
		}
		assert.Equal(t, 1, asked)
		assert.Empty(t, held)
		require.NoError(t, tx.Commit(ctx))
		assert.Equal(t, []int32{0}, held)
	})

	t.Run("DB-173 a full pool refuses the transaction for good", func(t *testing.T) {
		left := 0
		tx := begin(t, store.RequestTxOptions{
			AcquireTimeout: 20 * time.Millisecond,
			Admit:          func(context.Context) (func(), error) { return func() { left++ }, nil },
		})
		require.NoError(t, store.RequestTxRefusal(tx))
		busy, err := pool.Acquire(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "SELECT 1")
		busy.Release()

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, store.RequestTxRefusal(tx), context.DeadlineExceeded)
		assert.Equal(t, 1, left)
		_, err = tx.Exec(ctx, "SELECT 1")
		require.ErrorIs(t, err, context.DeadlineExceeded, "the pool has a connection again, and the request is still refused")
		require.Error(t, tx.Commit(ctx))
		assert.Equal(t, 1, left)
		assert.Zero(t, pool.Stat().AcquiredConns())
	})

	t.Run("DB-173 a request that is not admitted takes no connection", func(t *testing.T) {
		full := errors.New("full")
		tx := begin(t, store.RequestTxOptions{Admit: func(context.Context) (func(), error) { return nil, full }})
		acquired := pool.Stat().AcquireCount()
		require.ErrorIs(t, tx.QueryRow(ctx, "SELECT 1").Scan(new(int)), full)
		require.ErrorIs(t, store.RequestTxRefusal(tx), full)
		require.NoError(t, tx.Rollback(ctx))
		assert.Equal(t, acquired, pool.Stat().AcquireCount())
	})

	t.Run("DB-173 a statement whose caller is gone refuses nothing", func(t *testing.T) {
		tx := begin(t, store.RequestTxOptions{})
		gone, cancel := context.WithCancel(ctx)
		cancel()
		_, err := tx.Exec(gone, "SELECT 1")
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, store.RequestTxRefusal(tx))
		_, err = tx.Exec(ctx, "SELECT 1")
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
	})
}

// The one statement of a request can be its whole transaction. Whoever began it learns that it is stored, that it is
// not, or that nobody knows.
func TestCommitWith(t *testing.T) {
	ctx := t.Context()
	trips := &testutil.RoundTrips{}
	cfg := testDB.Pool.Config()
	cfg.MaxConns, cfg.MinConns = 1, 0
	cfg.ConnConfig.Tracer = trips
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = testDB.Pool.Exec(ctx, "CREATE UNLOGGED TABLE IF NOT EXISTS commit_with_probe (n int PRIMARY KEY, project text)")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Pool.Exec(context.Background(), "DROP TABLE IF EXISTS commit_with_probe") })
	projectID := testutil.ID("commit-with")

	begin := func(t *testing.T, timeout time.Duration) pgx.Tx {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, "TRUNCATE commit_with_probe")
		require.NoError(t, err)
		tx, err := store.BeginRequestTxWith(ctx, pool, projectID, store.RequestTxOptions{CommitTimeout: timeout})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		return tx
	}
	const insert = "INSERT INTO commit_with_probe SELECT $1::int, current_setting('app.current_project_id') RETURNING n"
	insertOne := func(ctx context.Context, db store.DBTX) error {
		var n int
		return db.QueryRow(ctx, insert, 1).Scan(&n)
	}
	stored := func(t *testing.T) (projects []string) {
		t.Helper()
		rows, err := testDB.Pool.Query(ctx, "SELECT project FROM commit_with_probe ORDER BY n")
		require.NoError(t, err)
		projects, err = pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return projects
	}

	t.Run("DB-175 the statement commits in its own round trip and ends the transaction", func(t *testing.T) {
		tx := begin(t, time.Second)
		require.True(t, store.CanCommitWith(tx))
		trips.Reset()
		require.NoError(t, store.CommitWith(ctx, tx, insertOne))

		assert.Equal(t, int64(1), trips.Count())
		assert.Equal(t, []string{projectID}, stored(t), "it is stored under the project before anybody ends the transaction")
		ended, unknown := store.RequestTxCommitted(tx)
		assert.True(t, ended)
		require.NoError(t, unknown)
		assert.Zero(t, pool.Stat().AcquiredConns())
		_, err := tx.Exec(ctx, "SELECT 1")
		require.ErrorIs(t, err, pgx.ErrTxClosed, "a later statement cannot commit on its own")
	})

	t.Run("DB-175 a statement that stored nothing leaves the transaction to go on", func(t *testing.T) {
		tx := begin(t, time.Second)
		for name, sql := range map[string]string{
			"refused by the server": "INSERT INTO commit_with_probe SELECT 1 / $1::int, '' RETURNING n",
			"no row":                "INSERT INTO commit_with_probe SELECT $1::int, '' WHERE false RETURNING n",
		} {
			require.Error(t, store.CommitWith(ctx, tx, func(ctx context.Context, db store.DBTX) error {
				return db.QueryRow(ctx, sql, 0).Scan(new(int))
			}), name)
			ended, unknown := store.RequestTxCommitted(tx)
			assert.False(t, ended, name)
			require.NoError(t, unknown, name)
		}
		_, err := tx.Exec(ctx, insert, 2)
		require.NoError(t, err)
		assert.Empty(t, stored(t), "the transaction is a transaction again")
		assert.False(t, store.CanCommitWith(tx))
		require.NoError(t, tx.Commit(ctx))
		assert.Equal(t, []string{projectID}, stored(t))
	})

	t.Run("DB-175 a statement with no answer has an unknown outcome", func(t *testing.T) {
		for name, lose := range map[string]string{
			"timed out":                   "SELECT 1 FROM pg_sleep(5) WHERE $1::int = 1",
			"the server ends the session": "SELECT 1 FROM pg_terminate_backend(pg_backend_pid()) WHERE $1::int = 1",
		} {
			tx := begin(t, 200*time.Millisecond)
			require.Error(t, store.CommitWith(ctx, tx, func(ctx context.Context, db store.DBTX) error {
				return db.QueryRow(ctx, lose, 1).Scan(new(int))
			}), name)
			ended, unknown := store.RequestTxCommitted(tx)
			assert.True(t, ended, name)
			require.Error(t, unknown, name)
			assert.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond, name)
		}
	})

	t.Run("DB-175 a statement goes on when its caller leaves", func(t *testing.T) {
		tx := begin(t, 5*time.Second)
		caller, leave := context.WithCancel(ctx)
		require.NoError(t, store.CommitWith(caller, tx, func(ctx context.Context, db store.DBTX) error {
			leave()
			return insertOne(ctx, db)
		}))
		assert.Len(t, stored(t), 1)
	})

	t.Run("DB-175 only a transaction with nothing in it can be one statement", func(t *testing.T) {
		for name, use := range map[string]func(pgx.Tx) error{
			"a statement was sent": func(tx pgx.Tx) error { _, err := tx.Exec(ctx, "SELECT 1"); return err },
			"a statement is kept":  func(tx pgx.Tx) error { return store.Defer(ctx, tx, store.Deferred{SQL: "SELECT 1"}) },
			"a savepoint is open":  func(tx pgx.Tx) error { _, err := tx.Begin(ctx); return err },
		} {
			tx := begin(t, time.Second)
			require.NoError(t, use(tx), name)
			assert.False(t, store.CanCommitWith(tx), name)
			require.Error(t, store.CommitWith(ctx, tx, insertOne), name)
			require.NoError(t, tx.Rollback(ctx))
		}
		assert.False(t, store.CanCommitWith(begin(t, 0)), "the caller has to ask for it")
	})
}

// A deferring transaction sends its BEGIN and its scope with the first statement, and that
// statement must already run under the scope of its context.
func TestDeferringTx_Isolation(t *testing.T) {
	ctx := t.Context()
	projects, jobs := requestTxProjects(t, ctx)
	pool := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil)
	q := store.NewWithContextRouting(store.NewScopedPool(pool, pool, false))
	visible := func(ctx context.Context, t *testing.T) []string {
		t.Helper()
		var ids []string
		require.NoError(t, q.WithDeferringTx(ctx, func(tx *store.Queries) error {
			return tx.WithDeferringTx(ctx, func(savepoint *store.Queries) error {
				for _, id := range jobs {
					if job, err := savepoint.GetJob(ctx, id); err == nil {
						ids = append(ids, job.ID)
					} else if !errors.Is(err, store.ErrJobNotFound) {
						return err
					}
				}
				return nil
			})
		}))
		return ids
	}

	for i := range projects {
		assert.Equal(t, []string{jobs[i]}, visible(store.ProjectScopedContext(ctx, projects[i]), t))
	}
	assert.Equal(t, jobs[:], visible(store.PlatformContext(ctx, store.PlatformRelay), t))
	assert.Empty(t, visible(ctx, t), "a context with no scope")
}

// A write that was kept back and is refused must fail its transaction: from FlushKept, or from the
// commit of a caller that never asked.
func TestDeferringTx_KeptWriteFails(t *testing.T) {
	ctx := t.Context()
	projects, _ := requestTxProjects(t, ctx)
	q := store.New(testDB.Pool)
	system := store.NewSystemScope("test")
	delivery := func(channel string) []domain.NotificationDelivery {
		return []domain.NotificationDelivery{{ChannelID: channel, ProjectID: projects[0], EventType: "run.failed", Payload: []byte(`{}`), Status: "pending"}}
	}
	count := func() (n int) {
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM notification_deliveries WHERE project_id = $1`, projects[0]).Scan(&n))
		return n
	}
	channel := &domain.NotificationChannel{
		ProjectID: projects[0], ChannelType: domain.ChannelTypeWebhook, Name: "ops", Config: []byte(`{"url":"https://example.com"}`), Enabled: true,
	}
	require.NoError(t, q.CreateNotificationChannel(ctx, channel))

	for name, flush := range map[string]bool{"at the flush": true, "at the commit": false} {
		t.Run(name, func(t *testing.T) {
			reached := false
			err := q.WithDeferringTx(ctx, func(tx *store.Queries) error {
				kept := tx.KeepWrites()
				require.NoError(t, kept.CreateOutboxNotificationDeliveries(ctx, system, delivery(channel.ID)))
				require.NoError(t, kept.CreateOutboxNotificationDeliveries(ctx, system, delivery(newID())), "nothing was sent yet")
				if flush {
					if err := tx.FlushKept(ctx); err != nil {
						return err
					}
				}
				reached = true
				return nil
			})
			require.ErrorContains(t, err, "notification_deliveries_channel_id_fkey")
			assert.Equal(t, !flush, reached)
			assert.Zero(t, count(), "the write before it went with it")
		})
	}

	require.NoError(t, q.WithDeferringTx(ctx, func(tx *store.Queries) error {
		return tx.KeepWrites().CreateOutboxNotificationDeliveries(ctx, system, delivery(channel.ID))
	}))
	assert.Equal(t, 1, count())
}
