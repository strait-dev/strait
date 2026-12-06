package scheduler

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/usage"
)

func overLimit() error {
	return fmt.Errorf("enqueue: %w", &usage.OverLimitError{ProjectID: "proj-1", Kind: "runs_per_month", Limit: 5, Used: 5})
}

func degradedUsage() error {
	return fmt.Errorf("enqueue: %w", &usage.DegradedError{Op: "lock", Err: errors.New("db down")})
}

func TestUsageLimit_Cron(t *testing.T) {
	t.Parallel()

	t.Run("USE-008 a refused cron fire is skipped like an admission limit", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isCronAdmissionLimitError(overLimit()))
		assert.False(t, isCronAdmissionLimitError(degradedUsage()), "an outage is an error, not a skip")
	})

	t.Run("a cron trigger refused by a usage limit does not retry", func(t *testing.T) {
		t.Parallel()
		attempts := 0
		q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
			attempts++
			return overLimit()
		}}
		cs := NewCronScheduler(context.Background(), &mockCronStore{}, q, nil)
		cs.triggerJob(context.Background(), domain.Job{ID: "job-1", ProjectID: "proj-1"})
		assert.Equal(t, 1, attempts)
	})
}

func TestUsageLimit_Debounce(t *testing.T) {
	t.Parallel()

	newStore := func() *mockDebounceStore {
		return &mockDebounceStore{
			duePending: []domain.DebouncePending{
				{ID: "dp-1", JobID: "job-1", ProjectID: "proj-1", FireAt: time.Now().Add(-time.Second)},
			},
			jobs: map[string]*domain.Job{
				"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60},
			},
		}
	}

	t.Run("a pending fire refused by a project limit is dropped", func(t *testing.T) {
		t.Parallel()
		ds := newStore()
		q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { return overLimit() }}
		NewDebouncePoller(ds, q, time.Second).poll(context.Background())

		require.Equal(t, []string{"dp-1"}, ds.completed)
		assert.Empty(t, ds.rescheduled)
	})

	t.Run("a pending fire hit by a usage outage is rescheduled", func(t *testing.T) {
		t.Parallel()
		ds := newStore()
		q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { return degradedUsage() }}
		NewDebouncePoller(ds, q, time.Second).poll(context.Background())

		assert.Empty(t, ds.completed)
		require.Len(t, ds.rescheduled, 1)
		assert.Equal(t, "dp-1", ds.rescheduled[0].id)
	})
}

func TestUsageLimit_OutboxClassification(t *testing.T) {
	t.Parallel()

	assert.Equal(t, outboxEnqueueTerminal, classifyOutboxEnqueueError(overLimit()),
		"a limit refusal quarantines the row instead of running it in the next period")
	assert.Equal(t, outboxEnqueueRetryable, classifyOutboxEnqueueError(degradedUsage()),
		"a usage outage retries the row")
}
