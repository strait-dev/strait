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
	"strait/internal/testutil"
)

// lostWorkflowRun is a workflow run on workers whose open task a worker holds.
type lostWorkflowRun struct {
	project, worker, run, task string
	claim                      int64
}

// seedLostWorkflowRun writes a worker-mode workflow run that is running on attempt of maxAttempts, the open task of
// its claim on a worker, and the rows saved says: "claim" for a step this claim saved, "earlier" for a step an
// earlier attempt saved, "" for none.
func seedLostWorkflowRun(t *testing.T, ctx context.Context, q *store.Queries, attempt, maxAttempts int, saved string) lostWorkflowRun {
	t.Helper()
	l := lostWorkflowRun{project: mustCreateJob(t, ctx, q, testutil.ID("project-lost-workflow")).ProjectID, worker: "w-" + uuid.NewString()}
	require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
		ID: l.worker, ProjectID: l.project, QueueName: "default", Queues: []string{"default"}, SlotsTotal: 2,
		Status: domain.WorkerStatusActive, CodeVersion: "v1", WorkflowSlugs: []string{"checkout"},
	}))
	workflow, version := uuid.NewString(), uuid.NewString()
	l.run = uuid.Must(uuid.NewV7()).String()
	_, err := testDB.Pool.Exec(ctx, `
		WITH f AS (INSERT INTO workflows (id, project_id, slug) VALUES ($1::uuid, $3, 'checkout-' || $1::text)),
		     v AS (INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
		               dispatch_mode, queue_name, protocol_version)
		           VALUES ($2, $3, $1, 'v1', sha256('v1'::bytea), 'checkout', $6, 'worker', 'default', '1.0'))
		INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, dispatch_mode,
		    queue_name, priority, queued_at)
		VALUES ($4, $3, 'workflow', $1, $2, 'queued', $5, $6, 'worker', 'default', 5, now())`,
		workflow, version, l.project, l.run, attempt, maxAttempts)
	require.NoError(t, err)
	require.NoError(t, q.UpdateRunStatus(ctx, l.run, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT claim_generation FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, l.run).Scan(&l.claim))
	if saved != "" {
		claim, savedOn := l.claim, attempt
		if saved == "earlier" {
			// A claim of an earlier attempt saved it; that attempt is over.
			claim, savedOn = l.claim-1, attempt-1
			_, err = testDB.Pool.Exec(ctx, `
				INSERT INTO run_attempts (run_id, attempt_number, project_id, outcome, started_at, finished_at, saved_steps, claim_generation)
				VALUES ($1, $2, $3, 'failed', transaction_timestamp(), now(), true, $4)`, l.run, savedOn, l.project, claim)
			require.NoError(t, err)
		} else {
			_, err = testDB.Pool.Exec(ctx, `UPDATE run_attempts SET saved_steps = true WHERE run_id = $1 AND outcome IS NULL`, l.run)
			require.NoError(t, err)
		}
		_, err = testDB.Pool.Exec(ctx, `
			INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, attempt, saved_claim, branch, name, kind, state, result)
			VALUES ($1, $2, $3, 0, $4, $5, '', 'charge', 'run', 'completed', '1')`, l.run, uuid.NewString(), l.project, savedOn, claim)
		require.NoError(t, err)
	}
	l.task = uuid.Must(uuid.NewV7()).String()
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: l.task, WorkerID: l.worker, RunID: l.run, ProjectID: l.project, Attempt: attempt, Status: domain.WorkerTaskStatusAccepted,
		Call: &domain.WorkerCall{Queue: "default", Claim: l.claim, Workflow: &domain.WorkerWorkflowCall{Slug: "checkout", CodeVersion: "v1"}},
	}))
	return l
}

// WFL-224, workflowcall rule 5: the disconnect sweep gives back the workflow run of a worker it lost, as it does a
// job run. Only an empty call spends an attempt: one whose claim saved a step goes back on the same attempt with
// its steps saved, and an empty call at the limit is left running for the reaper, as a job's last attempt is.
func TestRequeueOpenWorkerTasks_WorkflowRunOfALostWorker_WFL224(t *testing.T) {
	checkLostWorkflowRuns(t, nil)
}

// lostRunConform checks what the sweep did to a run it gave back: its state, how many attempts it spent, and
// the task row it failed.
type lostRunConform func(t *testing.T, state string, spent int, delivered, canceled bool)

// checkLostWorkflowRuns runs the cases of WFL-224, and hands each run the sweep gave back to conform when it is
// not nil.
func checkLostWorkflowRuns(t *testing.T, conform lostRunConform) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mustClean(t, ctx)
	q := mustStore(t)
	const reason = "worker disconnected before reporting result"

	for _, tc := range []struct {
		name                   string
		attempt, maxAttempts   int
		saved                  string
		state                  domain.RunStateName
		wantAttempt            int
		requeued, errorWritten bool
	}{
		{name: "the call saved nothing", attempt: 1, maxAttempts: 3, state: domain.RunStateQueued, wantAttempt: 2, requeued: true, errorWritten: true},
		{name: "the call saved a step", attempt: 1, maxAttempts: 3, saved: "claim", state: domain.RunStateQueued, wantAttempt: 1, requeued: true},
		{name: "the call saved a step on the last attempt", attempt: 3, maxAttempts: 3, saved: "claim", state: domain.RunStateQueued, wantAttempt: 3, requeued: true},
		{
			name: "an earlier attempt saved, so this empty call is the second", attempt: 3, maxAttempts: 3, saved: "earlier",
			state: domain.RunStateQueued, wantAttempt: 4, requeued: true, errorWritten: true,
		},
		{name: "the last empty call", attempt: 3, maxAttempts: 3, state: domain.RunStateRunning, wantAttempt: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := seedLostWorkflowRun(t, ctx, q, tc.attempt, tc.maxAttempts, tc.saved)

			lost, err := q.RequeueOpenWorkerTasks(ctx, l.worker, l.project, reason)
			require.NoError(t, err)
			assert.EqualValues(t, 1, lost.Tasks, "the task of the lost worker is failed")
			if tc.requeued {
				assert.Equal(t, []string{l.run}, lost.RequeuedRunIDs)
			} else {
				assert.Empty(t, lost.RequeuedRunIDs)
			}

			var (
				state     string
				attempt   int
				claim     int64
				runError  string
				steps     int
				taskState string
				delivered bool
				canceled  bool
			)
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT r.state, r.attempt, r.ready_generation, COALESCE(r.error, ''),
				       (SELECT count(*) FROM workflow_run_steps s WHERE s.run_id = r.id),
				       t.status, t.delivered_at IS NOT NULL, t.cancel_requested_at IS NOT NULL
				FROM runs r JOIN worker_tasks t ON t.id = $2 WHERE r.id = $1`, l.run, l.task).Scan(
				&state, &attempt, &claim, &runError, &steps, &taskState, &delivered, &canceled))
			assert.Equal(t, string(tc.state), state)
			assert.Equal(t, tc.wantAttempt, attempt)
			assert.Equal(t, "failed", taskState)
			if tc.requeued {
				assert.Greater(t, claim, l.claim, "the lost claim can no longer save or end the run")
			}
			if tc.saved != "" {
				assert.Equal(t, 1, steps, "a saved step stays saved, so the next call replays it")
			}
			if tc.errorWritten {
				assert.Equal(t, reason, runError)
			} else {
				assert.Empty(t, runError)
			}
			if tc.requeued && conform != nil {
				conform(t, state, attempt-tc.attempt, delivered, canceled)
			}
		})
	}
}
