package worker

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	orcstore "strait/internal/store"
)

// recordingWorkflowCaller records the late answers it was given to end.
type recordingWorkflowCaller struct {
	finished []workertask.Result
	claims   []int64
	move     orcstore.WorkflowCallMove
	err      error
}

func (r *recordingWorkflowCaller) RunCall(context.Context, string, int64) (orcstore.WorkflowCallMove, error) {
	return orcstore.WorkflowCallMove{}, nil
}

func (r *recordingWorkflowCaller) FinishWorkerCall(_ context.Context, _ string, claim int64, result workertask.Result) (orcstore.WorkflowCallMove, error) {
	r.finished = append(r.finished, result)
	r.claims = append(r.claims, claim)
	return r.move, r.err
}

// WFL-224: the answer to a workflow call that nobody waited for is ended by the workflow engine on the claim
// of its task, never through the job result path, and a run retention deleted closes the task.
func TestFinalizeWorkerRunResult_WorkflowCall_WFL224(t *testing.T) {
	t.Parallel()
	run := testRun(1)
	store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
		getRunFn: func(context.Context, string) (*domain.JobRun, error) {
			require.FailNow(t, "a workflow answer never reads the run as a job run")
			return nil, nil //nolint:nilnil // unreachable after FailNow
		},
	}}
	exec := newDeadlineExecutor(t, store, nil)
	task := answeredTask(run)
	task.Call = &domain.WorkerCall{Claim: 7, Workflow: &domain.WorkerWorkflowCall{Slug: "checkout", CodeVersion: "v1"}}
	answer := workertask.Result{AssignmentID: "task-1", Status: workertask.StatusSuccess, Output: json.RawMessage(`{"protocol":"1.0","outcome":"completed","met":0}`)}

	_, err := exec.FinalizeWorkerRunResult(t.Context(), task, answer)
	require.Error(t, err, "an executor without a workflow engine cannot end the call")

	caller := &recordingWorkflowCaller{move: orcstore.WorkflowCallMove{To: domain.RunStateCompleted}}
	exec.SetWorkflowCaller(caller)
	status, err := exec.FinalizeWorkerRunResult(t.Context(), task, answer)
	require.NoError(t, err)
	assert.Equal(t, workerTaskStatusFor(answer), status)
	assert.Equal(t, []int64{7}, caller.claims)
	assert.Equal(t, []workertask.Result{answer}, caller.finished)

	caller.err = orcstore.ErrRunNotFound
	status, err = exec.FinalizeWorkerRunResult(t.Context(), task, answer)
	require.NoError(t, err)
	assert.Equal(t, workerTaskStatusFor(answer), status)
}

// beatingWorkflowCaller reads, while the call is open, which claims the heartbeat sender holds, and sends one
// beat of them.
type beatingWorkflowCaller struct {
	recordingWorkflowCaller

	heartbeat *HeartbeatManager
	claims    map[string]int64
}

func (b *beatingWorkflowCaller) RunCall(ctx context.Context, _ string, _ int64) (orcstore.WorkflowCallMove, error) {
	_, b.claims = b.heartbeat.activeRuns()
	b.heartbeat.flush(ctx)
	return orcstore.WorkflowCallMove{}, nil
}

// RunsFindingWorkflowBeat and DrainFindingWorkflowBeat: a workflow call keeps the lease of its claim while it is
// open, over HTTP and on a worker, as a job attempt does (beatWorkflow in specs/runs and specs/drain). A call
// that saves no step for STALE_THRESHOLD is then not reaped while it runs, and a drain keeps beating it until
// it ends. The claim is given back when the call ends.
func TestExecuteWorkflowCall_BeatsWhileTheCallIsOpen(t *testing.T) {
	t.Parallel()
	for _, mode := range []domain.ExecutionMode{domain.ExecutionModeHTTP, domain.ExecutionModeWorker} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			beatWorkflowCall(t, mode)
		})
	}
}

// beatWorkflowCall runs one workflow call in mode, checks that it beat on its claim while it was open and gave
// the claim back, and returns the runs of the beat it sent.
func beatWorkflowCall(t *testing.T, mode domain.ExecutionMode) []string {
	t.Helper()
	st := &mockExecutorStore{}
	exec := newDeadlineExecutor(t, &deadlineExecutorStore{mockExecutorStore: st}, nil)
	caller := &beatingWorkflowCaller{heartbeat: exec.heartbeat}
	exec.SetWorkflowCaller(caller)
	run := testRun(1)
	run.Kind, run.ExecutionMode, run.ClaimGeneration = domain.RunKindWorkflow, mode, 5

	exec.executeWorkflowCall(t.Context(), run)
	assert.Equal(t, map[string]int64{run.ID: 5}, caller.claims, "the call beats on its claim while it is open")
	st.mu.Lock()
	beat := slices.Clone(st.heartbeatRunIDs)
	st.mu.Unlock()
	assert.Equal(t, []string{run.ID}, beat, "the beat sent during the call names the run")
	assert.Zero(t, exec.heartbeat.ActiveCount(), "the claim is given back when the call ends")
	return beat
}
