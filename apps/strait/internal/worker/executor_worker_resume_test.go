package worker

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/workers"
)

// resumeDispatcher keeps what the call of a worker was given to go on from.
type resumeDispatcher struct {
	WorkerRunDispatcher

	got *domain.CallResume
}

func (d *resumeDispatcher) WorkerDispatch(ctx context.Context, _ *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	d.got = workers.ResumeFromContext(ctx)
	return &workertask.Result{Status: workertask.StatusSuccess}, nil
}

func TestCallWorker_ARetryGoesOnFromTheLastCheckpoint_WRK096(t *testing.T) {
	t.Parallel()
	saved := time.Now().Add(-time.Minute).UTC()
	call := func(t *testing.T, attempt int, failed, state string) *domain.CallResume {
		t.Helper()
		dispatcher := &resumeDispatcher{}
		exec, _ := newWorkerModeExecutor(t, &mockExecutorStore{
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				if state == "" {
					return nil, nil //nolint:nilnil // a run with no checkpoint
				}
				return &domain.RunCheckpoint{State: json.RawMessage(state), CreatedAt: saved}, nil
			},
		}, dispatcher)
		run := testRun(1)
		run.Attempt, run.Error = attempt, failed
		_, err := exec.callWorker(t.Context(), run, workerModeJob(3))
		require.NoError(t, err)
		return dispatcher.got
	}

	got := call(t, 2, "boom", `{"at":2}`)
	require.NotNil(t, got)
	assert.JSONEq(t, `{"at":2}`, string(got.Checkpoint))
	assert.Equal(t, saved, got.CheckpointAt)
	assert.Equal(t, "boom", got.PreviousError)

	assert.Nil(t, call(t, 1, "", `{"at":2}`), "the first attempt goes on from nothing")
	assert.Nil(t, call(t, 2, "", ""))

	got = call(t, 2, "boom", `"`+strings.Repeat("x", maxCheckpointBytes)+`"`)
	require.NotNil(t, got)
	assert.Empty(t, got.Checkpoint, "a checkpoint over the limit is left out, as over HTTP")
}
