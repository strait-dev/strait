package scheduler

import (
	"testing"
	"time"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTRIG029_PlanSchedule(t *testing.T) {
	t.Parallel()
	nine := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	hourly := parseCronSchedule("0 * * * *", "UTC")
	require.NotNil(t, hourly)

	for name, tt := range map[string]struct {
		watermark time.Time
		changed   time.Time
		now       time.Time
		fire      *cronFire
	}{
		"TRIG-001 a schedule armed between two times fires nothing": {
			watermark: nine.Add(time.Minute), changed: nine.Add(time.Minute), now: nine.Add(time.Minute),
		},
		"TRIG-030 a due time looked at within seconds is on time": {
			watermark: nine, now: nine.Add(cronOnTimeWindow), fire: &cronFire{scheduledAt: nine},
		},
		"TRIG-029 several missed times make one catch-up of the latest": {
			watermark: nine, now: nine.Add(3*time.Hour + 5*time.Minute),
			fire: &cronFire{scheduledAt: nine.Add(3 * time.Hour), catchUp: true},
		},
		"TRIG-033 a missed time older than the definition is dropped": {
			watermark: nine, changed: nine.Add(time.Minute), now: nine.Add(5 * time.Minute),
		},
		"TRIG-008 an on-time fire of a definition changed this instant still fires": {
			watermark: nine, changed: nine.Add(time.Second), now: nine.Add(2 * time.Second),
			fire: &cronFire{scheduledAt: nine},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := planSchedule(hourly, tt.watermark, tt.changed, tt.now)

			assert.Equal(t, hourly.Next(tt.now), plan.next)
			require.Equal(t, tt.fire != nil, plan.fires)
			if tt.fire != nil {
				assert.True(t, tt.fire.scheduledAt.Equal(plan.fire.scheduledAt), "got %s", plan.fire.scheduledAt)
				assert.Equal(t, tt.fire.catchUp, plan.fire.catchUp)
			}
		})
	}

	t.Run("TRIG-024 an expression that never matches is parked", func(t *testing.T) {
		t.Parallel()
		never := parseCronSchedule("0 0 30 2 *", "UTC")
		require.NotNil(t, never)

		plan := planSchedule(never, nine, time.Time{}, nine)

		assert.False(t, plan.fires)
		assert.Equal(t, cronNever, plan.next)
	})
}

func TestTRIG045_DeferredScheduleKeepsItsWatermark(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	tomorrow := now.Add(24 * time.Hour)
	row := store.Schedule{
		Key:        store.ScheduleKey{Kind: store.ScheduleKindJob, TargetID: "job-1"},
		NextFireAt: now,
	}

	t.Run("TRIG-045 the retry delay doubles up to a minute", func(t *testing.T) {
		t.Parallel()
		current := row
		delays := make([]time.Duration, 0, 7)
		for range 7 {
			move := deferredSchedule(current, now, tomorrow)
			delays = append(delays, move.Next.Sub(now))
			require.NotNil(t, move.PendingSince)
			assert.True(t, now.Equal(*move.PendingSince), "the watermark stays where it was")
			assert.Equal(t, current.NextFireAt, move.Seen)
			current.NextFireAt, current.PendingSince, current.Attempts = move.Next, move.PendingSince, move.Attempts
		}
		assert.Equal(t, []time.Duration{
			2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second,
			time.Minute, time.Minute,
		}, delays)
	})

	t.Run("TRIG-045 a retry is never put off past the next scheduled time", func(t *testing.T) {
		t.Parallel()
		late := row
		late.Attempts = 10

		move := deferredSchedule(late, now, now.Add(10*time.Second))

		assert.Equal(t, now.Add(10*time.Second), move.Next)
	})
}
