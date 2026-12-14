//go:build integration

package wake_test

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/leakcheck"
	"strait/internal/testutil/tasks"
	"strait/internal/wake"
)

var wakeDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	wakeDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "wake")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	wakeDB.Cleanup(ctx)
	os.Exit(leakcheck.Verify(code))
}

// quiet is how long a test listens for a notification that must not come, or
// for a second one.
const quiet = 300 * time.Millisecond

type countingTracer struct{ ends atomic.Int64 }

func (c *countingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (c *countingTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {
	c.ends.Add(1)
}

type fixture struct {
	ctx context.Context
	// pool is instrumented and holds one connection, so a test sees what one
	// transaction leaves behind for the next.
	pool    *pgxpool.Pool
	project string
	// woken returns the channels notified, sorted, until quiet passes.
	woken func() []string
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	require.NoError(t, wakeDB.CleanTables(ctx))

	project := testutil.ID("wake-project")
	require.NoError(t, store.New(wakeDB.Pool).CreateProject(ctx,
		&domain.Project{ID: project, OrgID: testutil.ID("wake-org"), Name: "wake"}))

	cfg, err := pgxpool.ParseConfig(wakeDB.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = 1
	waker := wake.New(slog.New(slog.DiscardHandler))
	waker.Instrument(cfg)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)

	// The sender has a pool of its own, so a test that holds the only
	// instrumented connection does not hold the notification back.
	sender, err := pgxpool.New(ctx, wakeDB.ConnStr)
	require.NoError(t, err)
	runCtx, stop := context.WithCancel(ctx)
	wg := tasks.New(t)
	wg.Go(func() { waker.Run(runCtx, sender) })
	t.Cleanup(func() {
		stop()
		wg.Wait()
		pool.Close()
		sender.Close()
	})

	listener, err := pgx.Connect(ctx, wakeDB.ConnStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	_, err = listener.Exec(ctx, "LISTEN "+wake.Outbox+"; LISTEN "+wake.RunQueue+"; LISTEN "+wake.WebhookQueue+"; LISTEN "+wake.LogDrainQueue+
		"; LISTEN "+wake.NotificationQueue+"; LISTEN "+wake.DueRuns)
	require.NoError(t, err)

	woken := func() []string {
		var got []string
		for {
			waitCtx, cancel := context.WithTimeout(ctx, quiet)
			note, err := listener.WaitForNotification(waitCtx)
			cancel()
			if err != nil {
				require.NoError(t, ctx.Err())
				require.True(t, pgconn.Timeout(err), "listen: %v", err)
				slices.Sort(got)
				return got
			}
			got = append(got, note.Channel)
		}
	}
	return fixture{ctx: ctx, pool: pool, project: project, woken: woken}
}

const insertEvent = `
	INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
	VALUES ($1, 'run.state_changed', 'run', $2, '{}') RETURNING seq`

func (f fixture) insert(t *testing.T, db store.DBTX) {
	t.Helper()
	_, err := db.Exec(f.ctx, insertEvent, f.project, uuid.NewString())
	require.NoError(t, err)
}

var outboxOnce = []string{wake.Outbox}

func TestOutboxWake(t *testing.T) {
	t.Run("EVT-005 a committed transaction notifies once, after the commit", func(t *testing.T) {
		f := newFixture(t)
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(f.ctx) }()
		f.insert(t, tx)
		f.insert(t, tx)
		require.Empty(t, f.woken(), "nothing is sent before the commit")

		require.NoError(t, tx.Commit(f.ctx))

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-016 a statement outside a transaction notifies", func(t *testing.T) {
		f := newFixture(t)

		f.insert(t, f.pool)

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-016 a row read back from the insert notifies", func(t *testing.T) {
		f := newFixture(t)
		var seq int64

		require.NoError(t, f.pool.QueryRow(f.ctx, insertEvent, f.project, "returned").Scan(&seq))

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-016 a batch notifies", func(t *testing.T) {
		f := newFixture(t)
		batch := &pgx.Batch{}
		batch.Queue(insertEvent, f.project, "batched-1")
		batch.Queue(insertEvent, f.project, "batched-2")

		require.NoError(t, f.pool.SendBatch(f.ctx, batch).Close())

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-016 a copy notifies", func(t *testing.T) {
		f := newFixture(t)

		_, err := f.pool.CopyFrom(f.ctx, pgx.Identifier{"event_outbox"},
			[]string{"project_id", "topic", "aggregate_type", "aggregate_id", "payload"},
			pgx.CopyFromRows([][]any{{f.project, "run.state_changed", "run", "copied", []byte(`{}`)}}))
		require.NoError(t, err)

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-016 a write made by a capture trigger notifies", func(t *testing.T) {
		f := newFixture(t)

		require.NoError(t, store.New(f.pool).CreateProject(f.ctx,
			&domain.Project{ID: testutil.ID("wake-captured"), OrgID: testutil.ID("wake-org"), Name: "captured"}))

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-016 a session that silences notices still notifies", func(t *testing.T) {
		f := newFixture(t)

		require.NoError(t, pgx.BeginFunc(f.ctx, f.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(f.ctx, `SET LOCAL client_min_messages = error`); err != nil {
				return err
			}
			f.insert(t, tx)
			return nil
		}))

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-002 a rollback notifies nothing, then or on the next commit", func(t *testing.T) {
		f := newFixture(t)
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		f.insert(t, tx)
		require.NoError(t, tx.Rollback(f.ctx))
		require.Empty(t, f.woken())

		_, err = f.pool.Exec(f.ctx, `SELECT 1`)
		require.NoError(t, err)

		assert.Empty(t, f.woken())
	})

	t.Run("EVT-002 a commit the database refuses notifies nothing", func(t *testing.T) {
		f := newFixture(t)
		err := pgx.BeginFunc(f.ctx, f.pool, func(tx pgx.Tx) error {
			f.insert(t, tx)
			_, err := tx.Exec(f.ctx, `
				CREATE TEMP TABLE deferred (id int UNIQUE DEFERRABLE INITIALLY DEFERRED) ON COMMIT DROP;
				INSERT INTO deferred VALUES (1), (1)`)
			return err
		})
		var refused *pgconn.PgError
		require.ErrorAs(t, err, &refused)
		require.Equal(t, "23505", refused.Code)

		assert.Empty(t, f.woken())
	})

	t.Run("EVT-002 a commit of a failed transaction notifies nothing", func(t *testing.T) {
		f := newFixture(t)
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		f.insert(t, tx)
		_, err = tx.Exec(f.ctx, `SELECT 1 / 0`)
		require.Error(t, err)

		require.ErrorIs(t, tx.Commit(f.ctx), pgx.ErrTxCommitRollback)

		assert.Empty(t, f.woken())
	})

	t.Run("EVT-005 a failed savepoint does not lose the wake of the rows kept", func(t *testing.T) {
		f := newFixture(t)
		failure := errors.New("the savepoint is not wanted")

		require.NoError(t, pgx.BeginFunc(f.ctx, f.pool, func(tx pgx.Tx) error {
			f.insert(t, tx)
			err := pgx.BeginFunc(f.ctx, tx, func(savepoint pgx.Tx) error {
				if _, err := savepoint.Exec(f.ctx, `SELECT 1 / 0`); err == nil {
					return errors.New("the statement was meant to fail")
				}
				return failure
			})
			require.ErrorIs(t, err, failure)
			return nil
		}))

		assert.Equal(t, outboxOnce, f.woken())
	})

	t.Run("EVT-002 a transaction that writes no event notifies nothing", func(t *testing.T) {
		f := newFixture(t)

		require.NoError(t, pgx.BeginFunc(f.ctx, f.pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(f.ctx, `UPDATE event_outbox SET attempts = attempts WHERE project_id = $1`, f.project)
			return err
		}))

		assert.Empty(t, f.woken())
	})

	t.Run("EVT-002 a writer without the hook sends no notification", func(t *testing.T) {
		f := newFixture(t)

		f.insert(t, wakeDB.Pool)

		assert.Empty(t, f.woken(), "the transaction itself must not notify")
	})
}

func TestRunQueueWake(t *testing.T) {
	// onlyQueue drops the outbox wake the run's captured event owes.
	onlyQueue := func(channels []string) []string {
		return slices.DeleteFunc(channels, func(c string) bool { return c == wake.Outbox })
	}

	t.Run("DUR-065 runs notify when they become queued and only then", func(t *testing.T) {
		f := newFixture(t)
		queries := store.New(wakeDB.Pool)
		job := testutil.MustCreateJob(t, f.ctx, queries, &testutil.JobOpts{ProjectID: &f.project})
		delayed := testutil.MustCreateRun(t, f.ctx, store.New(f.pool), job,
			&testutil.RunOpts{Status: new(domain.RunStateScheduled)})
		require.Empty(t, onlyQueue(f.woken()), "a scheduled run wakes no executor")

		_, err := f.pool.Exec(f.ctx, `UPDATE runs SET state = 'queued' WHERE id = $1`, delayed.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{wake.RunQueue}, onlyQueue(f.woken()))

		_, err = f.pool.Exec(f.ctx, `UPDATE runs SET state = 'queued' WHERE id = $1`, delayed.ID)
		require.NoError(t, err)
		assert.Empty(t, onlyQueue(f.woken()), "a run that stays queued wakes no executor")

		testutil.MustCreateRun(t, f.ctx, store.New(f.pool), job, &testutil.RunOpts{Status: new(domain.RunStateQueued)})
		assert.Equal(t, []string{wake.RunQueue}, onlyQueue(f.woken()))

		_, err = wakeDB.Pool.Exec(f.ctx, `UPDATE runs SET next_retry_at = now() + interval '1 hour' WHERE id = $1`, delayed.ID)
		require.NoError(t, err)
		_, err = f.pool.Exec(f.ctx, `UPDATE runs SET next_retry_at = NULL WHERE id = $1`, delayed.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{wake.RunQueue}, onlyQueue(f.woken()), "a released retry becomes claimable")
	})
}

func TestDueRunWake(t *testing.T) {
	dueRuns := func(f fixture) []string {
		return slices.DeleteFunc(f.woken(), func(c string) bool { return c != wake.DueRuns })
	}
	leader := []string{wake.DueRuns}
	update := func(t *testing.T, f fixture, set, runID string) {
		t.Helper()
		_, err := f.pool.Exec(f.ctx, `UPDATE runs SET `+set+` WHERE id = $1`, runID)
		require.NoError(t, err)
	}

	t.Run("TRIG-121 a scheduled run wakes the leader when it comes due within its sleep", func(t *testing.T) {
		f := newFixture(t)
		job := testutil.MustCreateJob(t, f.ctx, store.New(wakeDB.Pool), &testutil.JobOpts{ProjectID: &f.project})
		scheduled := func(db store.DBTX, in time.Duration) *domain.JobRun {
			run := &domain.JobRun{
				ID: uuid.Must(uuid.NewV7()).String(), JobID: job.ID, ProjectID: f.project, Attempt: 1,
				Status: domain.RunStateScheduled, TriggeredBy: domain.TriggerManual, ScheduledAt: new(time.Now().Add(in)),
			}
			require.NoError(t, store.New(db).CreateRun(f.ctx, run))
			return run
		}
		scheduled(f.pool, time.Second)
		assert.Equal(t, leader, dueRuns(f))

		later := scheduled(f.pool, time.Hour)
		assert.Empty(t, dueRuns(f), "the leader looks again before a run this far ahead")

		update(t, f, "scheduled_at = now() + interval '1 second'", later.ID)
		assert.Equal(t, leader, dueRuns(f), "a run moved to a sooner time")
		update(t, f, "priority = 3", later.ID)
		assert.Empty(t, dueRuns(f), "a write that moves no due time")

		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		scheduled(tx, time.Second)
		require.NoError(t, tx.Rollback(f.ctx))
		assert.Empty(t, dueRuns(f), "a run that was rolled back")
	})

	t.Run("TRIG-121 a retry and a snooze wake the leader when they come due within its sleep", func(t *testing.T) {
		f := newFixture(t)
		queries := store.New(wakeDB.Pool)
		job := testutil.MustCreateJob(t, f.ctx, queries, &testutil.JobOpts{ProjectID: &f.project})
		for _, state := range []domain.RunStateName{domain.RunStateQueued, domain.RunStateWaiting} {
			run := testutil.MustCreateRun(t, f.ctx, queries, job, &testutil.RunOpts{Status: new(domain.RunStateRunning)})
			update(t, f, `state = '`+string(state)+`', next_retry_at = now() + interval '1 second'`, run.ID)
			assert.Equal(t, leader, dueRuns(f), state)
			update(t, f, `next_retry_at = now() + interval '1 hour'`, run.ID)
			assert.Empty(t, dueRuns(f), state)
			update(t, f, `next_retry_at = NULL`, run.ID)
			assert.Empty(t, dueRuns(f), state)
		}
	})
}

func TestInstrumentKeepsThePoolsHooks(t *testing.T) {
	t.Run("the tracer and notice handler already set still run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cfg, err := pgxpool.ParseConfig(wakeDB.ConnStr)
		require.NoError(t, err)
		tracer := &countingTracer{}
		var notices atomic.Int64
		cfg.ConnConfig.Tracer = tracer
		cfg.ConnConfig.OnNotice = func(*pgconn.PgConn, *pgconn.Notice) { notices.Add(1) }

		wake.New(slog.New(slog.DiscardHandler)).Instrument(cfg)
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(t, err)
		defer pool.Close()
		_, err = pool.Exec(ctx, `DO $$ BEGIN RAISE NOTICE 'hello'; END $$`)
		require.NoError(t, err)

		assert.Positive(t, tracer.ends.Load())
		assert.Equal(t, int64(1), notices.Load())
	})
}

func TestWebhookDeliveryWake(t *testing.T) {
	delivery := func(f fixture, status string, due time.Time) *domain.WebhookDelivery {
		return &domain.WebhookDelivery{
			ProjectID: f.project, WebhookURL: "https://example.com/hook", Status: status,
			MaxAttempts: 3, NextRetryAt: &due, Payload: []byte(`{}`),
		}
	}

	t.Run("EVT-135 a committed delivery that is due wakes the delivery workers", func(t *testing.T) {
		f := newFixture(t)
		require.NoError(t, store.New(f.pool).CreateWebhookDelivery(f.ctx,
			delivery(f, domain.WebhookStatusPending, time.Now().Add(-time.Second))))

		assert.Equal(t, []string{wake.WebhookQueue}, f.woken())
	})

	t.Run("EVT-135 a delivery due later, or rolled back, wakes nobody", func(t *testing.T) {
		f := newFixture(t)
		require.NoError(t, store.New(f.pool).CreateWebhookDelivery(f.ctx,
			delivery(f, domain.WebhookStatusPending, time.Now().Add(time.Hour))))
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		require.NoError(t, store.New(tx).CreateWebhookDelivery(f.ctx,
			delivery(f, domain.WebhookStatusPending, time.Now().Add(-time.Second))))
		require.NoError(t, tx.Rollback(f.ctx))

		assert.Empty(t, f.woken())
	})
}

func TestLogDrainWake(t *testing.T) {
	system := store.NewSystemScope("wake-test")
	fed := func(f fixture) []store.OutboxLogDrainRun {
		return []store.OutboxLogDrainRun{{ProjectID: f.project, RunID: uuid.Must(uuid.NewV7()).String()}}
	}

	t.Run("EVT-195 a committed feed wakes the log drain workers", func(t *testing.T) {
		f := newFixture(t)
		require.NoError(t, store.New(f.pool).CreateOutboxLogDrainRuns(f.ctx, system, fed(f)))

		assert.Equal(t, []string{wake.LogDrainQueue}, f.woken())
	})

	t.Run("EVT-195 a feed that is empty, or rolled back, wakes nobody", func(t *testing.T) {
		f := newFixture(t)
		require.NoError(t, store.New(f.pool).CreateOutboxLogDrainRuns(f.ctx, system, nil))
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		require.NoError(t, store.New(tx).CreateOutboxLogDrainRuns(f.ctx, system, fed(f)))
		require.NoError(t, tx.Rollback(f.ctx))

		assert.Empty(t, f.woken())
	})
}

func TestNotificationWake(t *testing.T) {
	channel := func(t *testing.T, f fixture) string {
		t.Helper()
		ch := &domain.NotificationChannel{
			ProjectID: f.project, Name: "wake", ChannelType: domain.ChannelTypeWebhook,
			Config: []byte(`{"url":"https://example.com/hook"}`), Enabled: true,
		}
		require.NoError(t, store.New(wakeDB.Pool).CreateNotificationChannel(f.ctx, ch))
		return ch.ID
	}
	insert := func(t *testing.T, f fixture, db store.DBTX, channelID string, dueIn time.Duration) {
		t.Helper()
		_, err := db.Exec(f.ctx, `
			INSERT INTO notification_deliveries (channel_id, project_id, event_type, payload, next_retry_at)
			VALUES ($1, $2, 'run.failed', '{}', now() + $3::interval)`, channelID, f.project, dueIn)
		require.NoError(t, err)
	}

	t.Run("EVT-341 a committed notification that is due wakes the notification workers", func(t *testing.T) {
		f := newFixture(t)
		insert(t, f, f.pool, channel(t, f), 0)

		assert.Equal(t, []string{wake.NotificationQueue}, f.woken())
	})

	t.Run("EVT-341 a notification due later, or rolled back, wakes nobody", func(t *testing.T) {
		f := newFixture(t)
		id := channel(t, f)
		insert(t, f, f.pool, id, time.Hour)
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		insert(t, f, tx, id, 0)
		require.NoError(t, tx.Rollback(f.ctx))

		assert.Empty(t, f.woken())
	})
}
