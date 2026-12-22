//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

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
