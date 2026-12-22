//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The end of a step is its save, and the end of a wait is when it closed: its row was saved when it opened. A step
// that goes on has no end, and tells when it goes on instead. Another project reads no times.
func TestReadWorkflowStepTimes_ByWhatEndedTheStep(t *testing.T) {
	w := newWorkflowWaits(t)
	run := w.runningWorkflow(t)

	nap := waitStepOf("nap", domain.StepTypeSleep, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 24 * time.Hour})
	paid := waitStepOf("paid", domain.StepTypeWaitForEvent, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"})
	paid.Branch = "first:0:a"
	paid.Key = domain.StepKey(paid.Branch, paid.Name, 0)
	require.Equal(t, store.WorkflowSaved, w.open(t, run, -1, nap, paid).Verdict)

	done, retried := domain.StepKey("", "done", 0), domain.StepKey("", "retried", 0)
	_, err := w.Pool.Exec(t.Context(), `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state,
			started_at, saved_at, next_try_at)
		VALUES ($1, $2, $4, 0, 1, '', 'done', 'run', 'completed', '2026-01-01T00:00:00Z', '2026-01-01T00:00:05Z', NULL),
		       ($1, $3, $4, 0, 1, '', 'retried', 'run', 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:05Z', '2026-01-01T00:01:00Z')`,
		run, done, retried, w.project)
	require.NoError(t, err)
	_, err = w.Pool.Exec(t.Context(), `UPDATE workflow_run_steps SET started_at = now() - interval '1 hour',
		saved_at = now() - interval '1 hour' WHERE run_id = $1 AND step_key = $2`, run, paid.Key)
	require.NoError(t, err)

	w.decideRace(t, run, "first", "b")
	require.NoError(t, w.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformScheduler), func(ctx context.Context, tx *store.Queries) error {
		return tx.CloseLostWorkflowWaits(ctx, []string{run})
	}))

	keys := []uuid.UUID{nap.Key, paid.Key, done, retried}
	times, err := w.q.ReadWorkflowStepTimes(t.Context(), scopedProject(w.project), run, keys)
	require.NoError(t, err)
	require.Len(t, times, 4)

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	require.NotNil(t, times[done].StartedAt)
	require.NotNil(t, times[done].FinishedAt)
	assert.True(t, times[done].StartedAt.Equal(start))
	assert.True(t, times[done].FinishedAt.Equal(start.Add(5*time.Second)), "the save ended the step")

	assert.Nil(t, times[retried].FinishedAt, "a step with tries left has not ended")
	require.NotNil(t, times[retried].NextTryAt)
	assert.True(t, times[retried].NextTryAt.Equal(start.Add(time.Minute)))

	assert.Nil(t, times[nap.Key].FinishedAt, "the sleep is open")
	require.NotNil(t, times[nap.Key].StartedAt)
	require.NotNil(t, times[nap.Key].WaitUntil)
	assert.Equal(t, 24*time.Hour, times[nap.Key].WaitUntil.Sub(*times[nap.Key].StartedAt))

	require.NotNil(t, times[paid.Key].FinishedAt)
	assert.Greater(t, times[paid.Key].FinishedAt.Sub(*times[paid.Key].StartedAt), 59*time.Minute, "a wait ends when it closes")
	assert.Nil(t, times[paid.Key].WaitUntil)

	other, err := w.q.ReadWorkflowStepTimes(t.Context(), scopedProject(newID()), run, keys)
	require.NoError(t, err)
	assert.Empty(t, other, "another project reads no times")
}
