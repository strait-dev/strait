package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestReaper_NotifyPipelineCallbackIgnoresCallbackError(t *testing.T) {
	t.Parallel()

	var called atomic.Int32
	cb := &mockPipelineCallback{
		onJobRunTerminalFn: func(_ context.Context, run *domain.JobRun) error {
			require.Equal(t, "run-terminal", run.ID)
			called.Add(1)
			return errors.New("callback failed")
		},
	}

	r := NewReaper(&mockReaperStore{}, time.Second, 30*time.Second, 0, 0, false, cb)
	r.notifyEndedRuns(context.Background(), []*domain.JobRun{{ID: "run-terminal"}})

	require.EqualValues(t, 1, called.Load())
}

// reapApprovalReminders dedup cleanup tests.
