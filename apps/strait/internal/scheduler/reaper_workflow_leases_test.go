package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// fakeWorkflowLeases records the passes of the sweep of workflow calls.
type fakeWorkflowLeases struct {
	thresholds []time.Duration
	err        error
}

func (f *fakeWorkflowLeases) SweepWorkflowLeases(_ context.Context, threshold time.Duration) (int, error) {
	f.thresholds = append(f.thresholds, threshold)
	return 1, f.err
}

// countingReaperStore is a reaper store that counts its lists of stale job runs.
func countingReaperStore() (reaperStore *mockReaperStore, listed *int) {
	listed = new(int)
	return &mockReaperStore{
		listStaleRunsFn: func(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
			*listed++
			return nil, nil
		},
	}, listed
}

// A workflow run has no job whose rules could judge it, so the stale pass hands its calls to the sweep of
// workflows, with the stale threshold of the job runs (specs/workflowcall, LeaseOut).
func TestReaper_ReapStale_SweepsWorkflowLeases(t *testing.T) {
	t.Parallel()

	t.Run("every stale pass sweeps the workflow calls too", func(t *testing.T) {
		t.Parallel()
		ms, _ := countingReaperStore()
		leases := &fakeWorkflowLeases{}
		r := NewReaper(ms, time.Second, 45*time.Second, 0, 0, false, nil).WithWorkflowLeases(leases)
		r.reapStale(context.Background())
		r.reapStale(context.Background())
		assert.Equal(t, []time.Duration{45 * time.Second, 45 * time.Second}, leases.thresholds)
	})

	t.Run("a failed sweep does not stop the pass over job runs", func(t *testing.T) {
		t.Parallel()
		ms, listed := countingReaperStore()
		leases := &fakeWorkflowLeases{err: errors.New("database down")}
		r := NewReaper(ms, time.Second, 45*time.Second, 0, 0, false, nil).WithWorkflowLeases(leases)
		r.reapStale(context.Background())
		assert.Len(t, leases.thresholds, 1)
		assert.Equal(t, 1, *listed)
	})

	t.Run("without a sweep the job runs are still reaped", func(t *testing.T) {
		t.Parallel()
		ms, listed := countingReaperStore()
		r := NewReaper(ms, time.Second, 45*time.Second, 0, 0, false, nil)
		r.reapStale(context.Background())
		assert.Equal(t, 1, *listed)
	})
}
