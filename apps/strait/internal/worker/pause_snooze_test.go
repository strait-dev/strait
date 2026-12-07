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
		expires   *time.Time
		want      time.Duration
	}{
		{name: "RUNS-168 a requested time is kept", requested: at(time.Minute), want: time.Minute},
		{name: "RUNS-169 no time wakes now"},
		{name: "RUNS-169 a past time wakes now", requested: at(-time.Hour)},
		{name: "RUNS-169 the present wakes now", requested: at(0)},
		{name: "RUNS-169 a huge delay is capped", requested: at(100 * 365 * 24 * time.Hour), want: maxSnoozeDelay},
		{name: "a start deadline that falls first wakes the run", requested: at(time.Hour), expires: at(time.Minute), want: time.Minute},
		{name: "a passed start deadline changes nothing", requested: at(time.Hour), expires: at(-time.Minute), want: time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			run := &domain.JobRun{ExpiresAt: tt.expires}

			assert.Equal(t, now.Add(tt.want), snoozeWakeAt(run, tt.requested, now))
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
