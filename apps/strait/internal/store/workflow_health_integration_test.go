//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The sample reads the runs of every project, so the test runs alone and compares samples taken before and after
// its own rows. It moves no run, so it records nothing for conform.
//
//nolint:paralleltest // the sample counts the runs of every project, which parallel tests would add to
func TestSampleWorkflowHealth_OBS110(t *testing.T) {
	q := mustStore(t)
	f := newVersionFixture(t, domain.VersionGoneHold, "v1")
	ctx := f.ctx
	before, err := q.SampleWorkflowHealth(ctx, 15*time.Minute)
	require.NoError(t, err)

	old := time.Now().Add(-time.Hour)
	recent := time.Now()
	insertRun := func(state string, updated time.Time, nextRetry *time.Time) string {
		t.Helper()
		id := newID()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload,
				attempt, max_attempts, ready_generation, updated_at, next_retry_at)
			VALUES ($1, $2, 'workflow', $3, 'http', $4, $5, '{}', 1, 3, 1, $6, $7)`,
			id, f.project, state, f.workflow, f.versions["v1"], updated, nextRetry)
		require.NoError(t, err)
		return id
	}
	insertAttempt := func(runID string, heartbeat time.Time, held bool) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at, version_held)
			VALUES ($1, $2, 1, 1, interval '30 seconds', $3, $4)`, runID, f.project, heartbeat, held)
		require.NoError(t, err)
	}
	insertWait := func(runID string, due *time.Time) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO workflow_run_waits (run_id, step_key, project_id, kind, due_at)
			VALUES ($1, gen_random_uuid(), $2, 'sleep', $3)`, runID, f.project, due)
		require.NoError(t, err)
	}

	// Stuck, one for each reason.
	insertRun("queued", old, nil)
	insertAttempt(insertRun("running", old, nil), old, false)
	insertRun("waiting", old, nil)
	overdue := insertRun("waiting", old, nil)
	insertWait(overdue, &old)

	// Not stuck: due later, a live lease, a wait not yet due, a wait with no time, and a recent move.
	later := time.Now().Add(time.Hour)
	insertRun("queued", old, &later)
	insertAttempt(insertRun("running", old, nil), recent, false)
	insertWait(insertRun("waiting", old, nil), &later)
	insertWait(insertRun("waiting", old, nil), nil)
	insertRun("queued", recent, nil)
	insertRun("waiting", recent, nil)

	// Held, and paused by a person.
	insertAttempt(insertRun("paused", old, nil), old, true)
	insertAttempt(insertRun("paused", old, nil), old, false)

	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state, result)
		VALUES ($1, gen_random_uuid(), $2, 0, 1, '', 'charge', 'run', 'completed', '{"ok": true}')`, overdue, f.project)
	require.NoError(t, err)

	after, err := q.SampleWorkflowHealth(ctx, 15*time.Minute)
	require.NoError(t, err)

	for _, reason := range store.WorkflowStuckReasons() {
		assert.Equal(t, int64(1), after.Stuck[reason]-before.Stuck[reason], reason)
	}
	assert.Equal(t, int64(1), after.Held-before.Held)
	assert.GreaterOrEqual(t, after.OldestHeld, 59*time.Minute)
	assert.Positive(t, after.JournalBytes)
	assert.GreaterOrEqual(t, after.JournalRows, int64(0))
}
