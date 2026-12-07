//go:build integration

package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET timeline_events = 9999 WHERE id = $1`, run.ID)
		require.NoError(t, err)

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
		var dropped int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT timeline_dropped FROM runs WHERE id = $1`, run.ID).Scan(&dropped))
		assert.Equal(t, 3, dropped, "the truncation row stands for the first of them")
	})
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

	t.Run("RUNS-265 outbox events carry ids and state, never customer data", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-265"))
		const marker = "customer-secret-value"
		run := baseRun(job, newID())
		run.Payload = []byte(`{"token":"` + marker + `","blob":"` + strings.Repeat("x", 100_000) + `"}`)
		run.Metadata = map[string]string{"note": marker}
		run.Tags = map[string]string{"tag": marker}
		require.NoError(t, q.CreateRun(ctx, run))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateFailed, map[string]any{
			"failure_reason": domain.FailureReasonJobError,
			"error":          marker,
		}))

		var events, leaked, widest int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*), count(*) FILTER (WHERE payload::text LIKE '%' || $2 || '%'),
			       max(length(payload::text))
			FROM event_outbox WHERE aggregate_type = 'run' AND aggregate_id = $1`,
			run.ID, marker).Scan(&events, &leaked, &widest))
		assert.Equal(t, 3, events)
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
