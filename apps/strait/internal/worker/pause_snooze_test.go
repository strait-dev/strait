package worker

import (
	"context"
	"strconv"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnoozeWakeAt(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *time.Time { return new(now.Add(d)) }

	tests := []struct {
		name      string
		requested *time.Time
		want      time.Duration
	}{
		{name: "RUNS-168 a requested time is kept", requested: at(time.Minute), want: time.Minute},
		{name: "RUNS-169 no time wakes now"},
		{name: "RUNS-169 a past time wakes now", requested: at(-time.Hour)},
		{name: "RUNS-169 the present wakes now", requested: at(0)},
		{name: "RUNS-169 a huge delay is capped", requested: at(100 * 365 * 24 * time.Hour), want: maxSnoozeDelay},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, now.Add(tt.want), snoozeWakeAt(tt.requested, now))
		})
	}
}

// DUR-095: a run's expiry is a time the database stamped, so a worker whose clock is off must
// not weigh it against its own wake time. The wake time is the worker's, and the write asks the
// store to hold it to the expiry.
func TestSnoozeLeavesTheExpiryToTheStore(t *testing.T) {
	t.Parallel()
	for name, expires := range map[string]time.Time{
		"an expiry an hour ahead of the worker clock":  time.Now().Add(time.Hour),
		"an expiry an hour behind the worker clock":    time.Now().Add(-time.Hour),
		"an expiry before the wake time of the worker": time.Now().Add(30 * time.Second),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &mockExecutorStore{}
			exec := newSnoozeTestExecutor(t, store, 3)
			run := testRun(2)
			run.Status = domain.RunStateRunning
			run.ExpiresAt = &expires
			wake := time.Now().Add(10 * time.Minute)

			exec.snoozeRun(context.Background(), run, "job bulkhead at capacity", &wake)

			updates := store.statusUpdates()
			require.Len(t, updates, 1)
			at, ok := updates[0].fields["next_retry_at"].(*time.Time)
			require.True(t, ok)
			assert.WithinDuration(t, wake, *at, time.Second, "the wake time is the one asked for")
			assert.Equal(t, true, updates[0].fields["next_retry_before_expiry"])
		})
	}
}

func TestSnoozeCap(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-168 a snooze waits on the same attempt", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 3)
		run := testRun(2)
		run.Status = domain.RunStateRunning

		exec.snoozeRun(context.Background(), run, "job bulkhead at capacity", new(time.Now().Add(time.Minute)))

		updates := store.statusUpdates()
		require.Len(t, updates, 1)
		assert.Equal(t, domain.RunStateWaiting, updates[0].to)
		assert.NotContains(t, updates[0].fields, "attempt")
	})

	t.Run("RUNS-170 one snooze past the cap ends the run dead_letter as a system error", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 3)
		run := testRun(1)
		run.Status = domain.RunStateRunning
		run.Metadata = map[string]string{"snooze_count": strconv.Itoa(3)}

		exec.snoozeRun(context.Background(), run, "job bulkhead at capacity", nil)

		updates := store.statusUpdates()
		require.NotEmpty(t, updates)
		last := updates[len(updates)-1]
		assert.Equal(t, domain.RunStateDeadLetter, last.to)
		assert.Equal(t, domain.FailureReasonSystemError, last.fields["failure_reason"])
	})
}
