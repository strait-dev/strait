package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// missedNine is the last fire time handled before each simulated outage.
var missedNine = time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

// missedJobStore returns an every-ten-minutes schedule that was defined long
// before the outage and has already fired at 09:00.
func missedJobStore(t *testing.T, change func(*domain.Job)) *trigJobStore {
	t.Helper()
	job := domain.Job{
		ID:        "job-missed",
		ProjectID: "proj-1",
		Cron:      "*/10 * * * *",
		Timezone:  "UTC",
		UpdatedAt: missedNine.Add(-24 * time.Hour),
	}
	if change != nil {
		change(&job)
	}
	st := trigNewJobStore(job)
	claimed, err := st.TryAcquireCronFire(context.Background(), job.ProjectID, cronFireKey(job.ID, missedNine), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	return st
}

// restartScheduler is a fresh process that leads one pass at now.
func restartScheduler(t *testing.T, st CronStore, sink *trigRunSink, now time.Time) *CronScheduler {
	t.Helper()
	cs := NewCronScheduler(st, sink.queue(), nil)
	setClock(cs, now)
	fireDue(t, cs)
	return cs
}

func TestTRIG029_OneRunForSeveralMissedTimes(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-029 three missed times make one run for the latest, and only once", func(t *testing.T) {
		t.Parallel()
		st := missedJobStore(t, nil)
		sink := &trigRunSink{}

		cs := restartScheduler(t, st, sink, missedNine.Add(35*time.Minute))
		fireDue(t, cs)
		restartScheduler(t, st, sink, missedNine.Add(36*time.Minute))

		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, cronFireKey("job-missed", missedNine.Add(30*time.Minute)), runs[0].IdempotencyKey)
	})

	t.Run("TRIG-029 the schedule goes on normally after the catch-up", func(t *testing.T) {
		t.Parallel()
		st := missedJobStore(t, nil)
		sink := &trigRunSink{}
		cs := restartScheduler(t, st, sink, missedNine.Add(35*time.Minute))

		setClock(cs, missedNine.Add(40*time.Minute))
		fireDue(t, cs)

		runs := sink.snapshot()
		require.Len(t, runs, 2)
		assert.Equal(t, cronFireKey("job-missed", missedNine.Add(40*time.Minute)), runs[1].IdempotencyKey)
	})

	t.Run("TRIG-029 a missed pipeline schedule is triggered once", func(t *testing.T) {
		t.Parallel()
		st := &mockCronStore{listCronPipelinesFn: func(context.Context) ([]domain.Pipeline, error) {
			return []domain.Pipeline{{
				ID: "wf-missed", ProjectID: "proj-1", Cron: "*/10 * * * *", CronTimezone: "UTC",
				Enabled: true, UpdatedAt: missedNine.Add(-time.Hour),
			}}, nil
		}}
		triggered := 0
		trigger := &mockPipelineTrigger{triggerPipelineFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.PipelineRun, error) {
			triggered++
			return &domain.PipelineRun{}, nil
		}}
		cs := NewCronScheduler(st, &mockQueue{}, trigger)
		setClock(cs, missedNine.Add(35*time.Minute))

		fireDue(t, cs)
		fireDue(t, cs)

		assert.Equal(t, 1, triggered)
	})
}

func TestTRIG030_DowntimeBoundaries(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		now   time.Time
		fired []time.Time
	}{
		{name: "TRIG-030 downtime shorter than a period replays nothing", now: missedNine.Add(9 * time.Minute)},
		{
			name:  "TRIG-030 downtime across exactly one time makes its run",
			now:   missedNine.Add(10 * time.Minute),
			fired: []time.Time{missedNine.Add(10 * time.Minute)},
		},
		{
			name:  "TRIG-030 downtime of several periods makes one run",
			now:   missedNine.Add(6 * time.Hour),
			fired: []time.Time{missedNine.Add(6 * time.Hour)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sink := &trigRunSink{}
			restartScheduler(t, missedJobStore(t, nil), sink, tc.now)

			runs := sink.snapshot()
			keys := make([]string, 0, len(runs))
			for _, run := range runs {
				keys = append(keys, run.IdempotencyKey)
			}
			want := make([]string, 0, len(tc.fired))
			for _, at := range tc.fired {
				want = append(want, cronFireKey("job-missed", at))
			}
			assert.Equal(t, want, keys)
		})
	}

	// The fake arms a schedule at its UpdatedAt, as the triggers arm the row when the schedule itself changes.
	t.Run("TRIG-030 a schedule armed after its latest time waits for the next one", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		st := missedJobStore(t, func(j *domain.Job) { j.UpdatedAt = missedNine.Add(31 * time.Minute) })
		restartScheduler(t, st, sink, missedNine.Add(35*time.Minute))
		assert.Zero(t, sink.count())
	})
}

// withoutTrace is the metadata of a run without its trace, which it has when a test before this one set a tracer.
func withoutTrace(metadata map[string]string) map[string]string {
	return lo.OmitByKeys(metadata, []string{domain.RunMetadataTraceParent})
}

func TestTRIG031_CatchUpIsMarkedOnTheRun(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-031 a catch-up run records its source, its scheduled time, and that it was missed", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		restartScheduler(t, missedJobStore(t, nil), sink, missedNine.Add(35*time.Minute))

		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, domain.TriggerCron, runs[0].TriggeredBy)
		assert.Equal(t, map[string]string{"_scheduled_at": "2026-06-01T09:30:00Z", "_catch_up": "true"}, withoutTrace(runs[0].Metadata))
	})

	t.Run("TRIG-031 a leader that arrives within seconds is not a catch-up", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		restartScheduler(t, missedJobStore(t, nil), sink, missedNine.Add(10*time.Minute+2*time.Second))

		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, map[string]string{"_scheduled_at": "2026-06-01T09:10:00Z"}, withoutTrace(runs[0].Metadata))
	})
}

func TestTRIG032_CatchUpFollowsTheOverlapPolicy(t *testing.T) {
	t.Parallel()

	cases := []struct {
		policy   domain.CronOverlapPolicy
		runs     int
		canceled int
	}{
		{policy: domain.OverlapPolicySkip, runs: 0},
		{policy: domain.OverlapPolicyAllow, runs: 1},
		{policy: domain.OverlapPolicyCancelRunning, runs: 1, canceled: 1},
	}
	for _, tc := range cases {
		t.Run("TRIG-032 catch-up with a run still active, overlap "+string(tc.policy), func(t *testing.T) {
			t.Parallel()
			st := missedJobStore(t, func(j *domain.Job) { j.CronOverlapPolicy = tc.policy })
			active, canceled := 1, 0
			st.countActiveRunsForJobFn = func(context.Context, string) (int, error) { return active, nil }
			st.cancelReplacedFn = func(context.Context, string, []string, string) ([]store.CanceledRun, error) {
				canceled++
				return nil, nil
			}
			sink := &trigRunSink{}
			restartScheduler(t, st, sink, missedNine.Add(35*time.Minute))

			// A skipped catch-up stays skipped when the active run is gone.
			active = 0
			restartScheduler(t, st, sink, missedNine.Add(36*time.Minute))

			assert.Equal(t, tc.runs, sink.count())
			assert.Equal(t, tc.canceled, canceled)
		})
	}
}

func TestTRIG033_CatchUpIsAnOrdinaryFire(t *testing.T) {
	t.Parallel()
	back := missedNine.Add(35 * time.Minute)

	t.Run("TRIG-033 over quota the catch-up is skipped and not retried", func(t *testing.T) {
		t.Parallel()
		st := missedJobStore(t, nil)
		queued := 1
		st.getProjectQuotaFn = func(_ context.Context, projectID string) (*store.ProjectQuota, error) {
			return &store.ProjectQuota{ProjectID: projectID, MaxQueuedRuns: 1}, nil
		}
		st.countProjectQueuedRunsFn = func(context.Context, string) (int, error) { return queued, nil }
		sink := &trigRunSink{}
		restartScheduler(t, st, sink, back)

		queued = 0
		restartScheduler(t, st, sink, back.Add(time.Minute))

		assert.Zero(t, sink.count())
	})

	t.Run("TRIG-033 outside the execution window the catch-up waits for it", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		st := missedJobStore(t, func(j *domain.Job) { j.ExecutionWindowCron = "* 22 * * *" })
		restartScheduler(t, st, sink, back)

		runs := sink.snapshot()
		require.Len(t, runs, 1)
		require.NotNil(t, runs[0].ScheduledAt)
		assert.Equal(t, time.Date(2026, time.June, 1, 22, 0, 0, 0, time.UTC), runs[0].ScheduledAt.UTC())
	})

	t.Run("TRIG-033 a paused schedule has no catch-up", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		st := missedJobStore(t, func(j *domain.Job) { j.Paused = true })
		restartScheduler(t, st, sink, back)
		assert.Zero(t, sink.count())
	})

	t.Run("TRIG-033 resuming replays nothing from the pause", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		// Resuming arms the schedule again, so every time before it is out of reach.
		st := missedJobStore(t, func(j *domain.Job) { j.UpdatedAt = back })
		restartScheduler(t, st, sink, back.Add(time.Minute))
		assert.Zero(t, sink.count())
	})

	t.Run("TRIG-033 a usage limit refusal is not retried", func(t *testing.T) {
		t.Parallel()
		st := missedJobStore(t, nil)
		attempts := 0
		q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
			attempts++
			return overLimit()
		}}
		for i := range 2 {
			cs := NewCronScheduler(st, q, nil)
			setClock(cs, back.Add(time.Duration(i)*time.Minute))
			fireDue(t, cs)
		}
		assert.Equal(t, 1, attempts)
	})

	t.Run("TRIG-033 a deleted job has no catch-up", func(t *testing.T) {
		t.Parallel()
		sink := &trigRunSink{}
		st := missedJobStore(t, nil)
		st.remove()
		restartScheduler(t, st, sink, back)
		assert.Zero(t, sink.count())
	})

	t.Run("TRIG-033 a failed pipeline trigger count leaves the fire for a later pass", func(t *testing.T) {
		t.Parallel()
		st := &replayPipelineStore{mockCronStore: &mockCronStore{}}
		countErr := errors.New("count failed")
		st.countRunningWfRunsFn = func(context.Context, string) (int, error) { return 0, countErr }
		triggered := 0
		cs := NewCronScheduler(st, &mockQueue{}, &mockPipelineTrigger{
			triggerPipelineFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.PipelineRun, error) {
				triggered++
				return &domain.PipelineRun{}, nil
			},
		})
		cs.now = fixedClock(missedNine)
		cs.triggerPipeline(context.Background(), domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", CronOverlapPolicy: domain.OverlapPolicySkip})

		assert.Zero(t, triggered)
		assert.Empty(t, st.kept, "an undecided fire keeps only its short lease")
	})
}
