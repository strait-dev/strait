package scheduler

import (
	"fmt"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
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

type countingCronSchedule struct {
	inner cron.Schedule
	calls int
}

func (s *countingCronSchedule) Next(t time.Time) time.Time {
	s.calls++
	return s.inner.Next(t)
}

func TestTRIG029_PlanScheduleWatermarkFastPath(t *testing.T) {
	t.Parallel()
	nine := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	hourly := parseCronSchedule("0 * * * *", "UTC")
	require.NotNil(t, hourly)
	everyMinute := parseCronSchedule("* * * * *", "UTC")
	require.NotNil(t, everyMinute)
	never := parseCronSchedule("0 0 30 2 *", "UTC")
	require.NotNil(t, never)

	t.Run("TRIG-029 watermark at a fire time costs at most three calls", func(t *testing.T) {
		t.Parallel()
		counted := &countingCronSchedule{inner: hourly}

		plan := planSchedule(counted, nine, time.Time{}, nine.Add(3*time.Second))

		require.True(t, plan.fires)
		assert.True(t, nine.Equal(plan.fire.scheduledAt))
		assert.False(t, plan.fire.catchUp)
		assert.True(t, nine.Add(time.Hour).Equal(plan.next))
		assert.LessOrEqual(t, counted.calls, 3)
	})

	t.Run("TRIG-029 watermark not a fire time skips the lookback", func(t *testing.T) {
		t.Parallel()
		counted := &countingCronSchedule{inner: hourly}

		plan := planSchedule(counted, nine.Add(30*time.Minute), time.Time{}, nine.Add(45*time.Minute))

		assert.False(t, plan.fires)
		assert.True(t, nine.Add(time.Hour).Equal(plan.next))
		assert.Equal(t, 1, counted.calls)
	})

	t.Run("TRIG-029 many missed minutes catch up to the latest", func(t *testing.T) {
		t.Parallel()
		now := nine.Add(3*24*time.Hour + 30*time.Second)

		plan := planSchedule(everyMinute, nine, time.Time{}, now)

		require.True(t, plan.fires)
		assert.True(t, now.Truncate(time.Minute).Equal(plan.fire.scheduledAt), "got %s", plan.fire.scheduledAt)
		assert.True(t, plan.fire.catchUp)
		assert.True(t, now.Truncate(time.Minute).Add(time.Minute).Equal(plan.next))
	})

	t.Run("TRIG-029 a zero watermark still fires the latest due time", func(t *testing.T) {
		t.Parallel()

		plan := planSchedule(hourly, time.Time{}, time.Time{}, nine.Add(2*time.Second))

		require.True(t, plan.fires)
		assert.True(t, nine.Equal(plan.fire.scheduledAt))
		assert.True(t, nine.Add(time.Hour).Equal(plan.next))
	})

	t.Run("TRIG-029 a future watermark fires nothing", func(t *testing.T) {
		t.Parallel()

		plan := planSchedule(hourly, nine.Add(2*time.Hour), time.Time{}, nine.Add(2*time.Second))

		assert.False(t, plan.fires)
		assert.True(t, nine.Add(time.Hour).Equal(plan.next))
	})

	t.Run("TRIG-024 a never-firing expression stays parked for any watermark", func(t *testing.T) {
		t.Parallel()
		for _, watermark := range []time.Time{{}, nine, nine.Add(time.Hour)} {
			plan := planSchedule(never, watermark, time.Time{}, nine)
			assert.False(t, plan.fires)
			assert.Equal(t, cronNever, plan.next)
		}
	})
}

func TestTRIG029_PlanScheduleWatermarksAcrossDST(t *testing.T) {
	t.Parallel()
	ny := trigMustLoad(t, "America/New_York")

	t.Run("TRIG-029 spring forward gap fires at the shifted time", func(t *testing.T) {
		t.Parallel()
		schedule := parseCronSchedule("30 2 * * *", "America/New_York")
		require.NotNil(t, schedule)
		gapEnd := time.Date(2026, time.March, 8, 7, 0, 0, 0, time.UTC)
		tomorrow := time.Date(2026, time.March, 9, 6, 30, 0, 0, time.UTC)

		plan := planSchedule(schedule, gapEnd.Add(-2*time.Hour), time.Time{}, gapEnd)
		require.True(t, plan.fires)
		assert.True(t, gapEnd.Equal(plan.fire.scheduledAt), "got %s", plan.fire.scheduledAt.UTC())
		assert.False(t, plan.fire.catchUp)
		assert.True(t, tomorrow.Equal(plan.next), "got %s", plan.next.UTC())

		plan = planSchedule(schedule, gapEnd, time.Time{}, gapEnd.Add(3*time.Second))
		require.True(t, plan.fires)
		assert.True(t, gapEnd.Equal(plan.fire.scheduledAt))
		assert.True(t, tomorrow.Equal(plan.next))

		plan = planSchedule(schedule, gapEnd.Add(time.Minute), time.Time{}, gapEnd.Add(time.Hour))
		assert.False(t, plan.fires)
		assert.True(t, tomorrow.Equal(plan.next))

		plan = planSchedule(schedule, time.Time{}, time.Time{}, gapEnd.Add(time.Second))
		require.True(t, plan.fires)
		assert.True(t, gapEnd.Equal(plan.fire.scheduledAt))
	})

	t.Run("TRIG-029 fall back repeated hour fires at the first occurrence only", func(t *testing.T) {
		t.Parallel()
		schedule := parseCronSchedule("30 1 * * *", "America/New_York")
		require.NotNil(t, schedule)
		firstOccurrence := time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC)
		secondPass := time.Date(2026, time.November, 1, 6, 10, 0, 0, time.UTC)
		tomorrow := time.Date(2026, time.November, 2, 6, 30, 0, 0, time.UTC)

		plan := planSchedule(schedule, firstOccurrence.Add(-30*time.Minute), time.Time{}, secondPass)
		require.True(t, plan.fires)
		assert.True(t, firstOccurrence.Equal(plan.fire.scheduledAt), "got %s", plan.fire.scheduledAt.UTC())
		assert.True(t, plan.fire.catchUp)
		assert.True(t, tomorrow.Equal(plan.next), "got %s", plan.next.UTC())

		plan = planSchedule(schedule, firstOccurrence, time.Time{}, firstOccurrence.Add(3*time.Second))
		require.True(t, plan.fires)
		assert.True(t, firstOccurrence.Equal(plan.fire.scheduledAt))
		assert.False(t, plan.fire.catchUp)
		assert.True(t, tomorrow.Equal(plan.next))

		plan = planSchedule(schedule, time.Date(2026, time.November, 1, 6, 0, 0, 0, time.UTC), time.Time{}, secondPass)
		assert.False(t, plan.fires)
		assert.Equal(t, "2026-11-02 01:30", plan.next.In(ny).Format("2006-01-02 15:04"))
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

func planBatchBenchmarkDue(now time.Time, expr func(int) (string, string)) store.DueSchedules {
	due := store.DueSchedules{Now: now}
	for i := range cronBatchSize {
		exprValue, zone := expr(i)
		due.Schedules = append(due.Schedules, store.Schedule{
			Key:        store.ScheduleKey{Kind: store.ScheduleKindJob, TargetID: fmt.Sprintf("00000000-0000-0000-0000-%012d", i)},
			ProjectID:  "00000000-0000-0000-0000-000000000001",
			NextFireAt: now.Add(-3 * time.Second).Truncate(time.Minute),
			Job: &domain.Job{
				ID: fmt.Sprintf("00000000-0000-0000-0000-%012d", i), ProjectID: "00000000-0000-0000-0000-000000000001",
				Cron: exprValue, Timezone: zone, Enabled: true,
			},
		})
	}
	return due
}

// BenchmarkPlanBatch is the planning of one batch of due schedules: parsing each
// expression and finding its latest due time and its next one.
func BenchmarkPlanBatch(b *testing.B) {
	cs := &CronScheduler{}
	now := time.Date(2026, time.June, 1, 9, 0, 3, 0, time.UTC)
	for name, expr := range map[string]func(i int) (string, string){
		"every-minute-utc": func(int) (string, string) { return "* * * * *", "UTC" },
		"hourly-utc":       func(i int) (string, string) { return fmt.Sprintf("%d * * * *", i%60), "UTC" },
		"daily-zone":       func(i int) (string, string) { return fmt.Sprintf("%d 9 * * *", i%60), "America/New_York" },
	} {
		due := planBatchBenchmarkDue(now, expr)
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cs.planBatch(due)
			}
		})
	}
}

func TestCronJobFireIdentityKeepsMinuteKeyAndScheduledTime(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, time.June, 1, 9, 0, 5, 0, time.UTC)

	runID, key, scheduledAtText := cronJobFireIdentity("job-1", at)

	assert.Len(t, runID, 36)
	assert.Equal(t, "schedule:job-1:2026-06-01T09:00:00Z", key)
	assert.Equal(t, "2026-06-01T09:00:05Z", scheduledAtText)
	metadata := cronRunMetadataAt(cronFire{scheduledAt: at, catchUp: true}, scheduledAtText)
	assert.Equal(t, map[string]string{
		cronMetaScheduledAt: "2026-06-01T09:00:05Z",
		cronMetaCatchUp:     "true",
	}, metadata)
}

//nolint:paralleltest // allocation measurement must run alone
func TestPlanBatchAllocationsAndOwnership(t *testing.T) {
	cs := &CronScheduler{}
	now := time.Date(2026, time.June, 1, 9, 0, 3, 0, time.UTC)
	due := planBatchBenchmarkDue(now, func(int) (string, string) { return "* * * * *", "UTC" })

	allocs := testing.AllocsPerRun(10, func() { cs.planBatch(due) })
	if allocs > 800 {
		t.Fatalf("every-minute batch allocated %.0f objects, want at most 800", allocs)
	}
	daily := planBatchBenchmarkDue(now, func(int) (string, string) { return "0 9 * * *", "America/New_York" })
	if allocs := testing.AllocsPerRun(10, func() { cs.planBatch(daily) }); allocs > 5 {
		t.Fatalf("daily batch with only moves allocated %.0f objects, want at most 5", allocs)
	}

	first := cs.planBatch(due)
	second := cs.planBatch(due)
	require.Len(t, first.jobs, cronBatchSize)
	require.Len(t, second.jobs, cronBatchSize)
	seenKeys := make(map[string]bool, len(first.jobs))
	for i := range first.jobs {
		fire := &first.jobs[i].fire
		assert.Len(t, fire.run.ID, 36)
		assert.Equal(t, fire.key, fire.run.IdempotencyKey)
		assert.NotEmpty(t, fire.run.Metadata[cronMetaScheduledAt])
		assert.False(t, seenKeys[fire.key], "fire %d reuses a fire key", i)
		seenKeys[fire.key] = true
	}
	first.jobs[0].fire.run.Metadata["owned_by_first"] = "1"
	assert.NotContains(t, first.jobs[1].fire.run.Metadata, "owned_by_first")
	assert.NotContains(t, second.jobs[0].fire.run.Metadata, "owned_by_first")
}
