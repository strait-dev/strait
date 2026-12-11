package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runJob runs job for span of fake time. Call it inside a synctest bubble.
func runJob(job Job, span time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		job.Run(ctx)
	}()
	time.Sleep(span)
	cancel()
	<-done
}

func TestJob(t *testing.T) {
	t.Parallel()

	t.Run("DUR-374 a job passes on every interval, after a failed pass too", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			passes := 0
			runJob(Job{Name: "failing", Interval: time.Minute, Pass: func(context.Context) error {
				passes++
				return errors.New("database is away")
			}}, 3*time.Minute+time.Second)

			assert.Equal(t, 3, passes)
		})
	})

	t.Run("DUR-374 a job at start passes before its first tick", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			passes := 0
			runJob(Job{Name: "at-start", Interval: time.Hour, AtStart: true, Pass: func(context.Context) error {
				passes++
				return nil
			}}, time.Second)

			assert.Equal(t, 1, passes)
		})
	})

	t.Run("DUR-374 a job with no interval passes every second", func(t *testing.T) {
		t.Parallel()
		for _, interval := range []time.Duration{0, -time.Second} {
			synctest.Test(t, func(t *testing.T) {
				passes := 0
				runJob(Job{Name: "clamped", Interval: interval, Pass: func(context.Context) error {
					passes++
					return nil
				}}, 2*time.Second+time.Millisecond)

				assert.Equal(t, 2, passes, "interval %s", interval)
			})
		}
	})

	t.Run("DUR-374 a job with a lock passes only while it holds it", func(t *testing.T) {
		t.Parallel()
		passes := 0
		job := Job{Name: "locked", LockID: 7, Pass: func(context.Context) error {
			passes++
			return nil
		}}

		held := &testAdvisoryLocker{acquired: false}
		job.Locker = held
		require.NoError(t, job.RunOnce(context.Background()))
		assert.Zero(t, passes, "another scheduler holds the lock")

		free := &testAdvisoryLocker{acquired: true}
		job.Locker = free
		require.NoError(t, job.RunOnce(context.Background()))
		assert.Equal(t, 1, passes)
		assert.Equal(t, 1, free.releaseCalls)
	})

	t.Run("DUR-374 the scheduler registers an added job only when it has a pass", func(t *testing.T) {
		t.Parallel()
		var disabled *BackpressureSampler
		st := &mockSchedulerStore{
			cron:   &mockCronStore{},
			poller: &mockPollerStore{},
			reaper: &mockReaperStore{},
			index:  &mockIndexMaintenanceStore{},
		}
		s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil,
			WithJobs(disabled.Job(), Job{Name: "empty"}),
			WithJobs(Job{Name: "added", Pass: func(context.Context) error { return nil }}))

		names := make([]string, 0, len(s.components()))
		for _, c := range s.components() {
			names = append(names, c.name)
		}
		assert.Equal(t, []string{
			"cron_leader", "poller", "reaper", "index_maintainer", "debounce_poller",
			"batch_flusher", "stats_aggregator", "pipeline_repair", "reaper_housekeeping", "added",
		}, names)
	})

	t.Run("DUR-374 each component keeps its name, its loop label and its pass at start", func(t *testing.T) {
		t.Parallel()
		type shape struct {
			name, loop string
			atStart    bool
		}
		jobs := []Job{
			(&DelayedPoller{}).Job(),
			(&Reaper{}).Job(),
			(&IndexMaintainer{}).Job(),
			(&DebouncePoller{}).Job(),
			(&BatchFlusher{}).Job(),
			(&StatsAggregator{}).Job(),
			CanaryJob(&canaryEvaluatorFake{}),
			(&AnomalyMonitor{}).Job(),
			(&PriorityPromoter{}).Job(),
			(&ReadyRunReconciler{}).Job(),
			(&ChainRelay{}).Job(),
			(&PartitionEnsurer{}).Job(),
			(&PartitionReclaimer{}).Job(),
			(&DLQAgeOut{}).Job(),
			(&DependencyRelease{}).Job(),
			(&OutboxFlusher{}).Job(),
			(&OutboxArchiver{}).Job(),
			(&PlanDriftMonitor{}).Job(),
			(&BackpressureSampler{}).Job(),
		}
		got := make([]shape, 0, len(jobs))
		for _, job := range jobs {
			got = append(got, shape{name: job.Name, loop: job.Loop, atStart: job.AtStart})
		}

		assert.Equal(t, []shape{
			{name: "poller", atStart: true},
			{name: "reaper", loop: "reaper"},
			{name: "index_maintainer", loop: "index-maintenance"},
			{name: "debounce_poller"},
			{name: "batch_flusher"},
			{name: "stats_aggregator", loop: "stats_aggregator"},
			{name: "canary_evaluator"},
			{name: "anomaly_monitor"},
			{name: "priority_promoter", atStart: true},
			{name: "ready_run_reconciler", loop: "ready-run-reconciler"},
			{name: "chain_relay", loop: "chain_relay"},
			{name: "partition_ensurer", atStart: true},
			{name: "partition_reclaimer", atStart: true},
			{name: "dlq_age_out", atStart: true},
			{name: "dependency_release", loop: "dependency-release"},
			{name: "outbox_flusher", atStart: true},
			{name: "outbox_archiver", atStart: true},
			{name: "plan_drift_monitor", atStart: true},
			{name: "backpressure_sampler", loop: "backpressure_sampler"},
		}, got)
	})
}
