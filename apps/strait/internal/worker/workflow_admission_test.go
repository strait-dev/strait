package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
)

// fakeAdmission answers every run with err, and counts the releases of what it admitted.
type fakeAdmission struct {
	err      error
	jobs     []*domain.Job
	released int
}

func (f *fakeAdmission) AdmitRun(_ context.Context, job *domain.Job, _ *domain.JobRun) (func(), error) {
	f.jobs = append(f.jobs, job)
	if f.err != nil {
		return nil, f.err
	}
	return func() { f.released++ }, nil
}

// endingWorkflowCaller records how admission ended a call it stopped.
type endingWorkflowCaller struct {
	recordingWorkflowCaller

	refused []int64
	dueAt   []time.Time
}

func (c *endingWorkflowCaller) RefuseCall(_ context.Context, _ string, claim int64, _ string) (orcstore.WorkflowCallMove, error) {
	c.refused = append(c.refused, claim)
	return orcstore.WorkflowCallMove{To: domain.RunStateFailed}, nil
}

func (c *endingWorkflowCaller) DeferCall(_ context.Context, _ string, _ int64, dueAt time.Time) (orcstore.WorkflowCallMove, error) {
	c.dueAt = append(c.dueAt, dueAt)
	return orcstore.WorkflowCallMove{To: domain.RunStateQueued}, nil
}

// A claim of a workflow run passes the run admission before its call, as a job run does (specs/budgets,
// WorkflowAdmits): an admitted call goes on and gives its reservation back after, a held one makes no call and
// stays paused, a refused one fails, and one whose limits could not be read is queued again later.
func TestAdmitWorkflowCallHoldsTheLimitsOfAJobRun(t *testing.T) {
	t.Parallel()
	run := testRun(1)
	run.Kind = domain.RunKindWorkflow
	run.ClaimGeneration = 4
	tests := []struct {
		name     string
		err      error
		call     bool
		refused  []int64
		deferred int
	}{
		{name: "admitted", call: true},
		{name: "held", err: ErrRunHeld},
		{name: "refused", err: ErrRunRefused, refused: []int64{4}},
		{name: "limits unread", err: errors.New("budget store down"), deferred: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			exec := newDeadlineExecutor(t, &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{}}, nil)
			admission := &fakeAdmission{err: tt.err}
			exec.runAdmission = admission
			caller := &endingWorkflowCaller{}
			exec.SetWorkflowCaller(caller)

			before := time.Now()
			release, call := exec.admitWorkflowCall(t.Context(), run)
			assert.Equal(t, tt.call, call)
			require.Equal(t, []*domain.Job{nil}, admission.jobs, "a workflow run is admitted with no job")
			if release != nil {
				release()
			}
			assert.Equal(t, btoi(tt.call), admission.released, "an admitted call releases what it reserved")
			assert.Equal(t, tt.refused, caller.refused)
			require.Len(t, caller.dueAt, tt.deferred)
			for _, due := range caller.dueAt {
				assert.False(t, due.Before(before.Add(admissionRetryDelay)), "a run whose limits were unread is queued later")
			}
		})
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}
