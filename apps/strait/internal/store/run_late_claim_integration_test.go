//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A move that names no claim takes whatever claim holds the run once it has the run's row lock. When
// it began under claim A and the run was requeued and claimed again while it waited, the slot and
// the attempt of claim B are not in the snapshot the move reads, and both must be let go all the
// same: a slot left behind takes one run off its job's limit until the run is deleted.

// moveUnderLaterClaim starts move while claim A of a running run is the only one there is, holds it
// at the run's row lock, hands the run to claim B on the given attempt, and lets the move go on.
func moveUnderLaterClaim(t *testing.T, ctx context.Context, runID string, attempt int, move func() error) {
	t.Helper()
	holder := holdRow(t, ctx, runRow, runID)
	blockedWrite(t, ctx, holder, move, func() { requeueAndClaim(t, ctx, holder, runID, attempt) })
}

// requeueAndClaim puts a running run back in the queue on the given attempt and claims it again, with
// the effects of the real statements.
func requeueAndClaim(t *testing.T, ctx context.Context, tx pgx.Tx, runID string, attempt int) {
	t.Helper()
	require.NoError(t, store.New(tx).UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateQueued,
		map[string]any{"attempt": attempt}))
	var claimed int
	require.NoError(t, tx.QueryRow(ctx, `
		WITH moved AS (
			UPDATE runs r SET state = 'running', started_at = now()
			WHERE r.id = $1 AND r.state = 'queued'
			RETURNING old.state AS from_state, r.*
		)`+store.RunClaimEffects("interval '30 seconds'")+`
		SELECT count(*) FROM moved`, runID).Scan(&claimed))
	require.Equal(t, 1, claimed)
}

// lateClaimRun is a running run with a parent and a pipeline step, so that every set move finds it.
type lateClaimRun struct {
	q                       *store.Queries
	run                     *domain.JobRun
	parentID, workflowRunID string
}

func newLateClaimRun(t *testing.T, ctx context.Context, q *store.Queries) lateClaimRun {
	t.Helper()
	projectID := testutil.ID("project-late-claim")
	job := mustCreateJob(t, ctx, q, projectID)
	parentJob := mustCreateJob(t, ctx, q, projectID)
	parent := baseRun(parentJob, newID())
	parent.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, parent))

	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	run.ParentRunID = parent.ID
	require.NoError(t, q.CreateRun(ctx, run))

	wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
	step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{JobID: &job.ID})
	workflowRun := testutil.MustCreateWorkflowRun(t, ctx, q, wf.ID, &testutil.WorkflowRunOpts{ProjectID: &projectID})
	testutil.MustCreateWorkflowStepRun(t, ctx, q, workflowRun.ID, step.ID, &testutil.WorkflowStepRunOpts{JobRunID: &run.ID})

	slots, open := runSlotsAndOpenAttempts(t, ctx, run.ID)
	require.Equal(t, 1, slots)
	require.Equal(t, 1, open)
	return lateClaimRun{q: q, run: run, parentID: parent.ID, workflowRunID: workflowRun.ID}
}

func TestDUR361_MoveWithoutAClaimFreesTheClaimTakenWhileItWaited(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	const anyAttempt = 0
	for _, tc := range []struct {
		name string
		want domain.RunStateName
		// attempt is the only attempt claim B can be on for the move to take it, or anyAttempt.
		attempt int
		move    func(f lateClaimRun) error
	}{
		{"one run canceled", domain.RunStateCanceled, anyAttempt, func(f lateClaimRun) error {
			return f.q.UpdateRunStatus(ctx, f.run.ID, domain.RunStateRunning, domain.RunStateCanceled, nil)
		}},
		{"one run paused", domain.RunStatePaused, anyAttempt, func(f lateClaimRun) error {
			return f.q.UpdateRunStatus(ctx, f.run.ID, domain.RunStateRunning, domain.RunStatePaused, nil)
		}},
		{"one run ended by the holder of its attempt", domain.RunStateCompleted, 1, func(f lateClaimRun) error {
			return f.q.UpdateRunStatusForActiveRun(ctx, f.run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil, 1)
		}},
		{"bulk cancel", domain.RunStateCanceled, anyAttempt, func(f lateClaimRun) error {
			_, err := f.q.BulkCancelRuns(ctx, []string{f.run.ID}, time.Now(), "stop")
			return err
		}},
		{"cancel of children", domain.RunStateCanceled, anyAttempt, func(f lateClaimRun) error {
			_, err := f.q.CancelChildRunsByParentIDs(ctx, []string{f.parentID}, time.Now(), "stop")
			return err
		}},
		{"cancel of descendants", domain.RunStateCanceled, anyAttempt, func(f lateClaimRun) error {
			_, err := f.q.CancelRunDescendants(ctx, f.parentID, time.Now(), "stop")
			return err
		}},
		{"cancel of a job's runs", domain.RunStateCanceled, anyAttempt, func(f lateClaimRun) error {
			_, err := f.q.CancelActiveRunsForJob(ctx, f.run.JobID, "stop")
			return err
		}},
		{"cancel of a workflow run's job runs", domain.RunStateCanceled, anyAttempt, func(f lateClaimRun) error {
			_, err := f.q.CancelJobRunsByWorkflowRun(ctx, f.workflowRunID, time.Now(), "stop")
			return err
		}},
		{"pause of a workflow run's job runs", domain.RunStatePaused, anyAttempt, func(f lateClaimRun) error {
			_, err := f.q.MarkJobRunsPausedByWorkflowRun(ctx, f.workflowRunID)
			return err
		}},
		{"batch that ends runs past their timeout", domain.RunStateTimedOut, anyAttempt, func(f lateClaimRun) error {
			return moveAll(ctx, f.q, store.RunMove{
				RunID: f.run.ID, From: domain.RunStateRunning, To: domain.RunStateTimedOut,
				Fields: map[string]any{"error": "run timeout exceeded"},
			})()
		}},
	} {
		for attempt, claimedAs := range map[int]string{1: "the same attempt", 2: "the next attempt"} {
			if tc.attempt != anyAttempt && tc.attempt != attempt {
				continue
			}
			t.Run(tc.name+", claimed again on "+claimedAs, func(t *testing.T) {
				mustClean(t, ctx)
				f := newLateClaimRun(t, ctx, q)

				moveUnderLaterClaim(t, ctx, f.run.ID, attempt, func() error { return tc.move(f) })

				require.Equal(t, tc.want, runState(t, ctx, q, f.run.ID), "the move took the run it waited for")
				slots, open := runSlotsAndOpenAttempts(t, ctx, f.run.ID)
				assert.Zero(t, slots, "a run that left running holds no slot")
				if tc.want == domain.RunStatePaused && attempt == 1 {
					assert.Equal(t, 1, open, "a pause suspends the attempt it could see")
				} else {
					assert.Zero(t, open, "a run that left running holds no open attempt of a claim the move could not see")
				}
			})
		}
	}
}

func TestDUR362_LostWorkerRequeueFreesTheClaimTakenWhileItWaited(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	requeue := func(t *testing.T, attempt int) (f claimedWorkerFixture, slots, open int) {
		t.Helper()
		require.NoError(t, env.Clean(ctx))
		f = seedClaimedWorkerTask(t, ctx, env, "late-claim")
		moveUnderLaterClaim(t, ctx, f.runID, attempt, func() error {
			_, err := f.q.RequeueOpenWorkerTasks(ctx, f.workerID, f.projectID, "worker disconnected")
			return err
		})
		slots, open = runSlotsAndOpenAttempts(t, ctx, f.runID)
		return f, slots, open
	}

	t.Run("claimed again on the same attempt", func(t *testing.T) {
		f, slots, open := requeue(t, 1)
		require.Equal(t, domain.RunStateQueued, runState(t, ctx, f.q, f.runID))
		assert.Zero(t, slots, "a queued run that holds its job's only slot can never be claimed")
		assert.Zero(t, open)
	})

	t.Run("claimed again on the next attempt, which the lost worker never had", func(t *testing.T) {
		f, slots, open := requeue(t, 2)
		require.Equal(t, domain.RunStateRunning, runState(t, ctx, f.q, f.runID))
		assert.Equal(t, 1, slots)
		assert.Equal(t, 1, open)
		task, err := f.q.GetWorkerTask(ctx, f.taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusFailed, task.Status)
	})
}

// A move that names its claim, or the silence of its holder, is refused once the run has another
// claim, and the slot and the attempt of that claim stay.
func TestDUR363_FencedMoveLeavesTheClaimTakenWhileItWaited(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	for _, tc := range []struct {
		name string
		move func(t *testing.T, run *domain.JobRun, claim int64) func() error
	}{
		{"batch finish under a claim", func(_ *testing.T, run *domain.JobRun, claim int64) func() error {
			return moveAll(ctx, q, completion(run, claim))
		}},
		{"batch move on the holder's silence alone", func(t *testing.T, run *domain.JobRun, _ int64) func() error {
			return moveAll(ctx, q, silentRequeue(t, ctx, run, 0))
		}},
		{"single finish under a claim", func(_ *testing.T, run *domain.JobRun, claim int64) func() error {
			return func() error {
				return q.UpdateRunStatus(store.WithRunClaim(ctx, run.ID, claim), run.ID,
					domain.RunStateRunning, domain.RunStateCompleted, nil)
			}
		}},
		{"single move on the holder's silence", func(t *testing.T, run *domain.JobRun, _ int64) func() error {
			beat := heartbeatOf(t, ctx, run.ID)
			return func() error {
				return q.UpdateRunStatus(store.WithRunSilentSince(ctx, run.ID, beat), run.ID,
					domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": 2})
			}
		}},
	} {
		for attempt, claimedAs := range map[int]string{1: "the same attempt", 2: "the next attempt"} {
			t.Run(tc.name+", claimed again on "+claimedAs, func(t *testing.T) {
				mustClean(t, ctx)
				run, claim := batchRun(t, ctx, q, testutil.ID("project-fenced-late-claim"))
				var err error
				move := tc.move(t, run, claim)

				moveUnderLaterClaim(t, ctx, run.ID, attempt, func() error {
					err = move()
					return nil
				})

				require.ErrorIs(t, err, store.ErrRunConflict)
				require.Equal(t, domain.RunStateRunning, runState(t, ctx, q, run.ID))
				slots, open := runSlotsAndOpenAttempts(t, ctx, run.ID)
				assert.Equal(t, 1, slots, "the slot of a running run stays")
				assert.Equal(t, 1, open, "the attempt of a running run stays open")
			})
		}
	}
}

// A batch can hold a run whose claim changed beside one whose claim did not: each slot is freed once,
// and the attempt the statement could see ends with the outcome of the move.
func TestDUR364_BatchMoveFreesTheSeenAndTheLaterClaim(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	project := testutil.ID("project-late-claim-batch")
	changed, _ := batchRun(t, ctx, q, project)
	kept, _ := batchRun(t, ctx, q, project)
	timeout := func(run *domain.JobRun) store.RunMove {
		return store.RunMove{RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateTimedOut}
	}

	moveUnderLaterClaim(t, ctx, changed.ID, 2, moveAll(ctx, q, timeout(changed), timeout(kept)))

	for run, outcome := range map[*domain.JobRun]string{changed: "canceled", kept: "timed_out"} {
		require.Equal(t, domain.RunStateTimedOut, runState(t, ctx, q, run.ID))
		slots, open := runSlotsAndOpenAttempts(t, ctx, run.ID)
		assert.Zero(t, slots)
		assert.Zero(t, open)
		var last string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT outcome FROM run_attempts WHERE run_id = $1 ORDER BY attempt_number DESC LIMIT 1`, run.ID).Scan(&last))
		assert.Equal(t, outcome, last, "a claim the move could not see made no call")
	}
}
