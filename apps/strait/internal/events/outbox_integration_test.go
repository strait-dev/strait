//go:build integration

package events_test

import (
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"strait/internal/testutil/leakcheck"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

var (
	eventsDB    *testutil.TestDB
	eventsRedis *testutil.TestRedis
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	eventsDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "events")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	eventsRedis, err = testutil.SetupSharedTestRedis(ctx, "events")
	if err != nil {
		log.Fatalf("setup test redis: %v", err)
	}
	code := m.Run()
	eventsRedis.Cleanup(ctx)
	eventsDB.Cleanup(ctx)
	os.Exit(leakcheck.Verify(code))
}

// outboxFixture is a project with one job, on empty tables.
type outboxFixture struct {
	ctx     context.Context
	queries *store.Queries
	// writer wakes the relay after its commits, as the server's pool does.
	writer  *pgxpool.Pool
	project string
	job     *domain.Job
}

func newOutboxFixture(t *testing.T) outboxFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	require.NoError(t, eventsDB.CleanTables(ctx))

	queries := store.New(eventsDB.Pool)
	key, err := store.DeriveAuditSigningKey("outbox-test-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)

	f := outboxFixture{ctx: ctx, queries: queries, writer: testutil.WakingPool(t, eventsDB.ConnStr)}
	f.project, f.job = f.newProject(t, "a")
	// Creating the project and job publishes cache events no test asks about.
	f.clearOutbox(t)
	return f
}

func (f outboxFixture) newProject(t *testing.T, label string) (string, *domain.Job) {
	t.Helper()
	id := testutil.ID("outbox-project-" + label)
	require.NoError(t, f.queries.CreateProject(f.ctx, &domain.Project{ID: id, OrgID: testutil.ID("outbox-org"), Name: label}))
	job := testutil.MustCreateJob(t, f.ctx, f.queries, &testutil.JobOpts{ProjectID: &id})
	return id, job
}

func (f outboxFixture) clearOutbox(t *testing.T) {
	t.Helper()
	_, err := eventsDB.Pool.Exec(f.ctx, `DELETE FROM event_outbox`)
	require.NoError(t, err)
}

func (f outboxFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, query, args...).Scan(&n))
	return n
}

func (f outboxFixture) event(aggregate string) events.Event {
	return events.Event{
		ProjectID:     f.project,
		Topic:         "run.state_changed",
		AggregateType: "run",
		AggregateID:   aggregate,
		Payload:       map[string]string{"run_id": aggregate, "project_id": f.project, "state": "queued"},
	}
}

// publish commits the events in one transaction.
func (f outboxFixture) publish(t *testing.T, published ...events.Event) {
	t.Helper()
	require.NoError(t, pgx.BeginFunc(f.ctx, f.writer, func(tx pgx.Tx) error {
		return events.Publish(f.ctx, tx, published...)
	}))
}

// listen returns a function that counts the notifications received within wait.
func (f outboxFixture) listen(t *testing.T) func(wait time.Duration) int {
	t.Helper()
	conn, err := eventsDB.Pool.Acquire(f.ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), `UNLISTEN *`)
		conn.Release()
	})
	_, err = conn.Exec(f.ctx, `LISTEN strait_outbox`)
	require.NoError(t, err)

	return func(wait time.Duration) int {
		ctx, cancel := context.WithTimeout(f.ctx, wait)
		defer cancel()
		received := 0
		for {
			if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
				return received
			}
			received++
		}
	}
}

func TestOutboxPublishTransaction(t *testing.T) {
	t.Run("EVT-001 a commit writes one unpublished row and notifies", func(t *testing.T) {
		f := newOutboxFixture(t)
		notifications := f.listen(t)
		span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{7}, SpanID: trace.SpanID{8}, TraceFlags: trace.FlagsSampled})

		tx, err := f.writer.Begin(f.ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(f.ctx) }()
		require.NoError(t, events.Publish(trace.ContextWithSpanContext(f.ctx, span), tx, f.event("run-1")))
		assert.Zero(t, notifications(300*time.Millisecond), "nothing is sent before the commit")
		require.NoError(t, tx.Commit(f.ctx))
		assert.Equal(t, 1, notifications(time.Second))

		var seq int64
		var id, topic, aggregate, payload, traceContext string
		var published *time.Time
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `
			SELECT seq, id::text, topic, aggregate_id, payload::text, trace_context, published_at FROM event_outbox`).
			Scan(&seq, &id, &topic, &aggregate, &payload, &traceContext, &published))
		assert.Positive(t, seq)
		assert.Equal(t, "run.state_changed", topic)
		assert.Equal(t, "run-1", aggregate)
		assert.Contains(t, payload, `"state": "queued"`)
		assert.Contains(t, traceContext, span.TraceID().String())
		assert.Nil(t, published)
		assert.Equal(t, uuid.Version(7), uuid.MustParse(id).Version())
	})

	t.Run("EVT-002 DB-046 DUR-070 a rollback leaves no row and no notification", func(t *testing.T) {
		f := newOutboxFixture(t)
		notifications := f.listen(t)

		tx, err := f.writer.Begin(f.ctx)
		require.NoError(t, err)
		require.NoError(t, events.Publish(f.ctx, tx, f.event("run-1")))
		require.NoError(t, tx.Rollback(f.ctx))

		assert.Zero(t, notifications(500*time.Millisecond))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox`))
	})

	t.Run("EVT-003 an error after the publish rolls back the change with it", func(t *testing.T) {
		f := newOutboxFixture(t)
		boom := errors.New("later step failed")
		other := testutil.ID("outbox-rolled-back")

		err := pgx.BeginFunc(f.ctx, eventsDB.Pool, func(tx pgx.Tx) error {
			project := &domain.Project{ID: other, OrgID: testutil.ID("outbox-org"), Name: "x"}
			if err := store.New(tx).CreateProject(f.ctx, project); err != nil {
				return err
			}
			if err := events.Publish(f.ctx, tx, f.event("run-1")); err != nil {
				return err
			}
			return boom
		})

		require.ErrorIs(t, err, boom)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM projects WHERE id = $1`, other))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox WHERE aggregate_id = 'run-1'`))
	})

	t.Run("EVT-004 the same event id twice keeps one row", func(t *testing.T) {
		f := newOutboxFixture(t)
		event := f.event("run-1")
		event.ID = uuid.Must(uuid.NewV7()).String()

		f.publish(t, event)
		f.publish(t, event)

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox`))
	})

	t.Run("EVT-005 a batch is invisible until commit and notifies once", func(t *testing.T) {
		f := newOutboxFixture(t)
		notifications := f.listen(t)

		tx, err := f.writer.Begin(f.ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(f.ctx) }()
		require.NoError(t, events.Publish(f.ctx, tx, f.event("run-1"), f.event("run-2"), f.event("run-3")))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox`))
		require.NoError(t, tx.Commit(f.ctx))

		assert.Equal(t, 1, notifications(time.Second))
		rows, err := eventsDB.Pool.Query(f.ctx, `SELECT aggregate_id FROM event_outbox ORDER BY seq`)
		require.NoError(t, err)
		order, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		assert.Equal(t, []string{"run-1", "run-2", "run-3"}, order)
	})

	t.Run("EVT-009 an oversized event leaves the transaction usable", func(t *testing.T) {
		f := newOutboxFixture(t)
		big := f.event("run-1")
		big.Payload = strings.Repeat("a", events.MaxPayloadBytes)

		require.NoError(t, pgx.BeginFunc(f.ctx, eventsDB.Pool, func(tx pgx.Tx) error {
			require.ErrorIs(t, events.Publish(f.ctx, tx, big), events.ErrPayloadTooLarge)
			_, err := tx.Exec(f.ctx, `SELECT 1`)
			return err
		}))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox`))
	})
}

func TestOutboxTenantScope(t *testing.T) {
	// scoped runs fn as the application role, scoped to project.
	scoped := func(t *testing.T, f outboxFixture, project string, fn func(tx pgx.Tx)) {
		t.Helper()
		tx, err := eventsDB.Pool.Begin(f.ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(f.ctx) }()
		_, err = tx.Exec(f.ctx, `SET LOCAL ROLE strait_app`)
		require.NoError(t, err)
		require.NoError(t, store.New(tx).SetProjectContext(f.ctx, project))
		fn(tx)
	}

	t.Run("EVT-013 another project does not see the row", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, _ := f.newProject(t, "b")
		f.clearOutbox(t)
		event := f.event("run-1")
		event.EnvironmentID = testutil.ID("outbox-environment")
		f.publish(t, event)

		scoped(t, f, f.project, func(tx pgx.Tx) {
			var environment string
			require.NoError(t, tx.QueryRow(f.ctx, `SELECT environment_id::text FROM event_outbox`).Scan(&environment))
			assert.Equal(t, event.EnvironmentID, environment)
		})
		scoped(t, f, other, func(tx pgx.Tx) {
			var n int
			require.NoError(t, tx.QueryRow(f.ctx, `SELECT count(*) FROM event_outbox`).Scan(&n))
			assert.Zero(t, n)
		})
	})

	t.Run("EVT-014 a scoped transaction cannot publish for another project", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, _ := f.newProject(t, "b")
		f.clearOutbox(t)

		scoped(t, f, other, func(tx pgx.Tx) {
			require.ErrorIs(t, events.Publish(f.ctx, tx, f.event("run-1")), events.ErrForeignProject)
			// The policy refuses the same row written around Publish.
			_, err := tx.Exec(f.ctx, `
				INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
				VALUES ($1, 'run.state_changed', 'run', 'x', '{}')`, f.project)
			require.Error(t, err)
		})
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox`))
	})
}

// topics returns the outbox topics of one aggregate, oldest first.
func (f outboxFixture) topics(t *testing.T, aggregateType string) []string {
	t.Helper()
	rows, err := eventsDB.Pool.Query(f.ctx, `
		SELECT topic || ':' || coalesce(payload->>'state', '') FROM event_outbox
		WHERE aggregate_type = $1 ORDER BY seq`, aggregateType)
	require.NoError(t, err)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return out
}

func TestOutboxCapture(t *testing.T) {
	t.Run("EVT-001 a run publishes its creation and its end", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil))

		assert.Equal(t, []string{"run.created:queued", "run.state_changed:canceled"}, f.topics(t, "run"))
	})

	t.Run("EVT-001 a resumed run publishes that it is queued", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		_, err := eventsDB.Pool.Exec(f.ctx, `UPDATE runs SET state = 'paused' WHERE id = $1`, run.ID)
		require.NoError(t, err)
		f.clearOutbox(t)

		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStatePaused, domain.RunStateQueued, nil))

		assert.Equal(t, []string{"run.state_changed:queued"}, f.topics(t, "run"))
	})

	t.Run("EVT-037 a job change publishes a cache event", func(t *testing.T) {
		f := newOutboxFixture(t)
		_, err := eventsDB.Pool.Exec(f.ctx, `UPDATE jobs SET name = 'renamed' WHERE id = $1`, f.job.ID)
		require.NoError(t, err)

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox WHERE topic = 'cache.job' AND aggregate_id = $1`, f.job.ID))
	})
}

func FuzzOutboxPayloadCarriesNoRunValues(f *testing.F) {
	f.Add("canary-input-7f3a")
	f.Add("sk_live_canary_secret")

	f.Fuzz(func(t *testing.T, canary string) {
		// A short or odd string can occur in an id or fail to be stored.
		if len(canary) < 12 || strings.ContainsFunc(canary, func(r rune) bool {
			return !strings.ContainsRune("abcdefghijklmnopqrstuvwxyz_-0123456789", r)
		}) || !strings.ContainsAny(canary, "ghijklmnopqrstuvwxyz") {
			t.Skip()
		}
		fixture := newOutboxFixture(t)
		run := testutil.MustCreateRun(t, fixture.ctx, fixture.queries, fixture.job,
			&testutil.RunOpts{Payload: []byte(`{"input":"` + canary + `"}`)})
		require.NoError(t, fixture.queries.UpdateRunStatus(fixture.ctx, run.ID, domain.RunStateQueued, domain.RunStateCanceled,
			map[string]any{"error": canary}))

		require.NotZero(t, fixture.count(t, `SELECT count(*) FROM event_outbox`))
		assert.Zero(t, fixture.count(t, `SELECT count(*) FROM event_outbox WHERE payload::text LIKE '%' || $1 || '%'`, canary),
			"EVT-011 payloads hold ids and states only")
	})
}
