package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestRunsDebounceFireOnUnavailableJob(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		job  domain.Job
	}{
		{"disabled", domain.Job{ID: "job-1", Enabled: false}},
		{"paused", domain.Job{ID: "job-1", Enabled: true, Paused: true}},
	}
	for _, tc := range cases {
		t.Run("RUNS-046 a due debounce row of a "+tc.name+" job creates no run and is claimed and completed once", func(t *testing.T) {
			t.Parallel()
			job := tc.job
			ds := &mockDebounceStore{
				duePending: []domain.DebouncePending{
					{ID: "dp-1", JobID: "job-1", ProjectID: "proj-1", FireAt: time.Now().Add(-time.Second)},
				},
				jobs: map[string]*domain.Job{"job-1": &job},
			}
			enqueued := 0
			q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
				enqueued++
				return nil
			}}
			poller := NewDebouncePoller(ds, q, time.Second)

			poller.poll(context.Background())
			poller.poll(context.Background())

			assert.Zero(t, enqueued, "no run is created")
			require.Equal(t, []string{"dp-1"}, ds.claimed[:1])
			assert.Equal(t, []string{"dp-1"}, ds.completed[:1], "the pending row is completed, so the sweep has nothing left to fire")
			assert.Empty(t, ds.rescheduled, "the row is not pushed back for a later fire")
		})
	}
}
