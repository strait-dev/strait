//go:build integration

package store_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func runTimelineTypes(t *testing.T, ctx context.Context, runID string) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx,
		`SELECT type FROM run_events WHERE run_id = $1 ORDER BY created_at, id`, runID)
	require.NoError(t, err)
	types, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return types
}

func TestRunTimelineCap(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-095 the event past 10,000 is one truncation row and the move still succeeds", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-095"))
		run := mustCreateRun(t, ctx, q, job)
		seedTimelineCount(t, ctx, run.ID, 9999)

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.Equal(t, []string{"state_changed"}, runTimelineTypes(t, ctx, run.ID), "the 10,000th is kept")

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStatePaused, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStatePaused, domain.RunStateQueued, nil))
		require.NoError(t, q.InsertEvent(ctx, &domain.RunEvent{
			RunID: run.ID, Type: domain.EventLog, Level: "info", Message: "past the cap",
		}))

		assert.Equal(t, []string{"state_changed", "timeline_truncated"}, runTimelineTypes(t, ctx, run.ID))
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
		assert.Equal(t, 3, timelineDropped(t, ctx, run.ID), "the truncation row stands for the first of them")
	})

	t.Run("RUNS-413 the move that ends a run is kept past the cap and not counted", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-413"))
		run := mustCreateRun(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		seedTimelineCount(t, ctx, run.ID, 10000)
		require.NoError(t, q.InsertEvent(ctx, logEvents(run.ID, 1)[0]))
		require.Equal(t, 1, timelineDropped(t, ctx, run.ID))

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateDeadLetter,
			map[string]any{"failure_reason": domain.FailureReasonJobError}))

		assert.Equal(t, []string{
			"run moved to running", "timeline is full; later events are dropped",
			"run moved to dead_letter",
		}, runTimelineMessages(t, ctx, run.ID))
		assert.Equal(t, 1, timelineDropped(t, ctx, run.ID))
	})

	running := func(t *testing.T, name string) *domain.JobRun {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID(name))
		run := mustCreateRun(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		return run
	}

	t.Run("RUNS-095 a batch that crosses 10,000 keeps what fits and writes one truncation row", func(t *testing.T) {
		run := running(t, "project-runs-095-batch")
		seedTimelineCount(t, ctx, run.ID, 9998)

		accepted, err := q.InsertEventsForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, logEvents(run.ID, 5), 1)
		require.NoError(t, err)
		assert.Equal(t, 2, accepted)
		assert.Equal(t, []string{"state_changed", "log", "log", "timeline_truncated"}, runTimelineTypes(t, ctx, run.ID))
		assert.Equal(t, []string{"run moved to running", "0", "1", "timeline is full; later events are dropped"},
			runTimelineMessages(t, ctx, run.ID))
		assert.Equal(t, 3, timelineDropped(t, ctx, run.ID))

		accepted, err = q.InsertEventsForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, logEvents(run.ID, 4), 1)
		require.NoError(t, err)
		assert.Zero(t, accepted)
		assert.Len(t, runTimelineTypes(t, ctx, run.ID), 4)
		assert.Equal(t, 7, timelineDropped(t, ctx, run.ID))
	})

	t.Run("RUNS-095 moves and batches of one run share one cap of 10,000", func(t *testing.T) {
		run := running(t, "project-runs-095-full")
		total := 0
		for range 11 {
			accepted, err := q.InsertEventsForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, logEvents(run.ID, 1000), 1)
			require.NoError(t, err)
			total += accepted
		}

		assert.Equal(t, 9999, total, "the move into running took the first place")
		assert.Len(t, runTimelineTypes(t, ctx, run.ID), 10001)
	})

	t.Run("RUNS-095 concurrent batches and moves never pass the cap", func(t *testing.T) {
		run := running(t, "project-runs-095-race")
		seedTimelineCount(t, ctx, run.ID, 9900)

		wg := tasks.New(t)
		for range 6 {
			wg.Go(func() {
				for range 10 {
					_, err := q.InsertEventsForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, logEvents(run.ID, 7), 1)
					assert.NoError(t, err)
				}
			})
		}
		wg.Go(func() {
			for range 20 {
				assert.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
				assert.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateRunning, nil))
			}
		})
		wg.Wait()

		types := runTimelineTypes(t, ctx, run.ID)
		// The row of the first move, the 100 places left, and the truncation row.
		assert.Len(t, types, 102)
		assert.Equal(t, 1, lo.Count(types, "timeline_truncated"))
	})

	t.Run("RUNS-095 an event is counted without rewriting the run", func(t *testing.T) {
		run := running(t, "project-runs-095-row")
		before := runRowVersion(t, ctx, run.ID)

		require.NoError(t, q.InsertEventForActiveRun(ctx, scopedProject(run.ProjectID), logEvents(run.ID, 1)[0], 1))
		require.NoError(t, q.InsertEvent(ctx, logEvents(run.ID, 1)[0]))
		_, err := q.InsertEventsForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, logEvents(run.ID, 3), 1)
		require.NoError(t, err)

		assert.Equal(t, before, runRowVersion(t, ctx, run.ID))
		assert.Len(t, runTimelineTypes(t, ctx, run.ID), 6)
	})

	t.Run("RUNS-095 a batch of a superseded attempt writes nothing", func(t *testing.T) {
		run := running(t, "project-runs-095-stale")

		_, err := q.InsertEventsForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, logEvents(run.ID, 2), 2)

		require.ErrorIs(t, err, store.ErrRunConflict)
		assert.Equal(t, []string{"state_changed"}, runTimelineTypes(t, ctx, run.ID))
	})
}

func seedTimelineCount(t *testing.T, ctx context.Context, runID string, events int) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO run_timeline_counts (run_id, events) VALUES ($1, $2)
		ON CONFLICT (run_id) DO UPDATE SET events = excluded.events`, runID, events)
	require.NoError(t, err)
}

func timelineDropped(t *testing.T, ctx context.Context, runID string) int {
	t.Helper()
	var dropped int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT dropped FROM run_timeline_counts WHERE run_id = $1`, runID).Scan(&dropped))
	return dropped
}

func runTimelineMessages(t *testing.T, ctx context.Context, runID string) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx,
		`SELECT message FROM run_events WHERE run_id = $1 ORDER BY created_at, id`, runID)
	require.NoError(t, err)
	messages, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return messages
}

// runRowVersion names the stored version of a run row: an update makes a new one.
func runRowVersion(t *testing.T, ctx context.Context, runID string) string {
	t.Helper()
	var version string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT ctid::text || ' ' || xmin::text FROM runs WHERE id = $1`, runID).Scan(&version))
	return version
}

// logEvents returns n log events whose messages are their positions.
func logEvents(runID string, n int) []*domain.RunEvent {
	events := make([]*domain.RunEvent, n)
	for i := range events {
		events[i] = &domain.RunEvent{RunID: runID, Type: domain.EventLog, Level: "info", Message: strconv.Itoa(i)}
	}
	return events
}

// runRows is everything a move writes for one run.
type runRows struct {
	State                    string
	Outbox, Events, Attempts int
}

func readRunRows(t *testing.T, ctx context.Context, runID string) runRows {
	t.Helper()
	var rows runRows
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT r.state,
		       (SELECT count(*) FROM event_outbox o WHERE o.aggregate_type = 'run' AND o.aggregate_id = r.id::text),
		       (SELECT count(*) FROM run_events e WHERE e.run_id = r.id),
		       (SELECT count(*) FROM run_attempts a WHERE a.run_id = r.id)
		FROM runs r WHERE r.id = $1`, runID).Scan(&rows.State, &rows.Outbox, &rows.Events, &rows.Attempts))
	return rows
}

func TestRunMoveOutbox(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-263 each move writes one outbox event, in order", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-263"))
		run := mustCreateRun(t, ctx, q, job)

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued,
			map[string]any{"attempt": 2}))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil))

		assert.Equal(t, []string{"queued"}, runOutboxStates(t, ctx, run.ID, "run.created"))
		assert.Equal(t, []string{"running", "queued", "canceled"},
			runOutboxStates(t, ctx, run.ID, "run.state_changed"))
	})

	t.Run("RUNS-264 a failure after the state write leaves no row of the move", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-264"))
		run := mustCreateRun(t, ctx, q, job)
		before := readRunRows(t, ctx, run.ID)
		boom := errors.New("fails after the move")

		err := q.WithTxQueries(ctx, func(tq *store.Queries) error {
			if err := tq.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil); err != nil {
				return err
			}
			return boom
		})

		require.ErrorIs(t, err, boom)
		assert.Equal(t, before, readRunRows(t, ctx, run.ID))
	})

	t.Run("RUNS-265 RUNS-286 outbox events carry ids and state, never customer data", func(t *testing.T) {
		mustClean(t, ctx)
		const marker = "customer-secret-value"
		job := baseJob(newID(), testutil.ID("project-runs-265"))
		job.WebhookSecret = marker
		job.EndpointSigningSecret = marker
		require.NoError(t, q.CreateJob(ctx, job))
		customerRun := func() *domain.JobRun {
			run := baseRun(job, newID())
			run.Payload = []byte(`{"token":"` + marker + `","blob":"` + strings.Repeat("x", 100_000) + `"}`)
			run.Metadata = map[string]string{"note": marker}
			run.Tags = map[string]string{"tag": marker}
			require.NoError(t, q.CreateRun(ctx, run))
			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
			return run
		}
		result := []byte(`{"answer":"` + marker + `"}`)
		failed, completed := customerRun(), customerRun()
		require.NoError(t, q.UpdateRunStatus(ctx, failed.ID, domain.RunStateRunning, domain.RunStateFailed, map[string]any{
			"failure_reason": domain.FailureReasonJobError,
			"error":          marker,
			"result":         result,
		}))
		require.NoError(t, q.UpdateRunStatus(ctx, completed.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"result": result}))

		for _, run := range []*domain.JobRun{failed, completed} {
			got, err := q.GetRun(ctx, run.ID)
			require.NoError(t, err)
			require.Contains(t, string(got.Result), marker, "the run itself holds the result")
		}
		var events, leaked, widest int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*), count(*) FILTER (WHERE o::text LIKE '%' || $2 || '%'),
			       max(length(payload::text))
			FROM event_outbox o WHERE project_id = $1`,
			job.ProjectID, marker).Scan(&events, &leaked, &widest))
		assert.GreaterOrEqual(t, events, 6, "created, running and the end of both runs")
		assert.Zero(t, leaked)
		assert.Less(t, widest, 1024)
	})
}

// A state change carries the level of its outcome, so a log drain filtered to
// errors and warnings still learns that a run did not succeed.
func TestRunTimelineLevels(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	crashed := map[string]any{"failure_reason": domain.FailureReasonCrash}
	cases := []struct {
		to     domain.RunStateName
		level  string
		fields map[string]any
	}{
		{to: domain.RunStateCompleted, level: "info"},
		{to: domain.RunStateWaiting, level: "info"},
		{to: domain.RunStateQueued, level: "info"},
		{to: domain.RunStateFailed, level: "error", fields: crashed},
		{to: domain.RunStateTimedOut, level: "error"},
		{to: domain.RunStateDeadLetter, level: "error", fields: crashed},
		{to: domain.RunStateCanceled, level: "warn"},
	}
	for _, c := range cases {
		t.Run("EVT-190 a move to "+string(c.to)+" is "+c.level, func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-timeline-levels"))
			run := mustCreateRun(t, ctx, q, job)
			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))

			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, c.to, c.fields))

			var running, final string
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT (SELECT level FROM run_events WHERE run_id = $1 AND data->>'to' = 'running'),
				       (SELECT level FROM run_events WHERE run_id = $1 AND data->>'to' = $2)`,
				run.ID, c.to).Scan(&running, &final))
			assert.Equal(t, "info", running)
			assert.Equal(t, c.level, final)
		})
	}
}
