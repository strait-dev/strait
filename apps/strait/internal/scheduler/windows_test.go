package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// windowFire runs one cron fire of job at the given instant and returns its run.
//
//nolint:gocritic // the helper takes its own copy of the job
func windowFire(t *testing.T, st *mockCronStore, job domain.Job, at time.Time) domain.JobRun {
	t.Helper()
	sink := &trigRunSink{}
	cs := NewCronScheduler(st, sink.queue(), nil)
	cs.now = fixedClock(at)
	cs.triggerJob(context.Background(), job)
	runs := sink.snapshot()
	require.Len(t, runs, 1)
	return runs[0]
}

func TestTRIG049_CronFireInsideAndOutsideTheWindow(t *testing.T) {
	t.Parallel()
	// The window is evaluated at the fire, and a delayed start must be ahead of
	// the real clock too, so the fire times lie in the future.
	nine := time.Date(2031, time.June, 2, 9, 0, 0, 0, time.UTC)
	job := domain.Job{ID: "job-window", ProjectID: "proj-1", Cron: "0 9 * * *", Timezone: "UTC", RunTTLSecs: 600}

	t.Run("TRIG-049 inside the window the run starts at once", func(t *testing.T) {
		t.Parallel()
		inside := job
		inside.ExecutionWindowCron = "* 9-17 * * *"
		run := windowFire(t, &mockCronStore{}, inside, nine)
		assert.Nil(t, run.ScheduledAt)
	})

	t.Run("TRIG-049 outside the window the run waits for it, and its TTL starts then", func(t *testing.T) {
		t.Parallel()
		outside := job
		outside.ExecutionWindowCron = "* 22-23 * * *"
		run := windowFire(t, &mockCronStore{}, outside, nine)

		opens := time.Date(2031, time.June, 2, 22, 0, 0, 0, time.UTC)
		require.NotNil(t, run.ScheduledAt)
		assert.Equal(t, opens, run.ScheduledAt.UTC())
		require.NotNil(t, run.ExpiresAt)
		assert.Equal(t, opens.Add(10*time.Minute), run.ExpiresAt.UTC())
	})

	t.Run("TRIG-049 a job without a time zone reads the window in the project's", func(t *testing.T) {
		t.Parallel()
		projectZone := job
		projectZone.Timezone = ""
		projectZone.ExecutionWindowCron = "* 22 * * *"
		st := &mockCronStore{getProjectQuotaFn: func(_ context.Context, projectID string) (*store.ProjectQuota, error) {
			return &store.ProjectQuota{ProjectID: projectID, Timezone: "Asia/Tokyo"}, nil
		}}
		run := windowFire(t, st, projectZone, nine)

		require.NotNil(t, run.ScheduledAt)
		assert.Equal(t, time.Date(2031, time.June, 2, 13, 0, 0, 0, time.UTC), run.ScheduledAt.UTC())
	})
}

func TestTRIG050_CronWindowFollowsLocalTimeAcrossDST(t *testing.T) {
	t.Parallel()
	job := domain.Job{
		ID: "job-window-dst", ProjectID: "proj-1", Cron: "0 0 * * *", Timezone: "America/New_York",
		ExecutionWindowCron: "* 9 * * *",
	}
	ny := trigMustLoad(t, "America/New_York")

	for _, tc := range []struct {
		name string
		day  time.Time
		utc  int
	}{
		{name: "TRIG-050 before the spring change 09:00 local is 14:00 UTC", day: time.Date(2031, time.March, 8, 0, 0, 0, 0, ny), utc: 14},
		{name: "TRIG-050 on the spring change day 09:00 local is 13:00 UTC", day: time.Date(2031, time.March, 9, 0, 0, 0, 0, ny), utc: 13},
		{name: "TRIG-050 on the fall change day 09:00 local is 14:00 UTC", day: time.Date(2031, time.November, 2, 0, 0, 0, 0, ny), utc: 14},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := windowFire(t, &mockCronStore{}, job, tc.day)

			require.NotNil(t, run.ScheduledAt)
			assert.Equal(t, tc.utc, run.ScheduledAt.UTC().Hour())
			assert.Equal(t, 9, run.ScheduledAt.In(ny).Hour())
			assert.Equal(t, tc.day.Day(), run.ScheduledAt.In(ny).Day())
		})
	}
}
