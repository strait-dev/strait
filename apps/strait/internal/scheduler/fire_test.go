package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rollbackCronStore gives the in-memory claims transaction semantics: an error
// from the fire takes its claim back, as a Postgres rollback would.
type rollbackCronStore struct {
	*trigJobStore
}

func (s *rollbackCronStore) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	s.cronFireMu.Lock()
	before := maps.Clone(s.cronFireKeys)
	s.cronFireMu.Unlock()

	if err := fn(ctx, &cronFakeTx{}); err != nil {
		s.cronFireMu.Lock()
		s.cronFireKeys = before
		s.cronFireMu.Unlock()
		return err
	}
	return nil
}

// replayWorkflowStore is a store whose workflow fires can be replayed.
type replayWorkflowStore struct {
	*mockCronStore
	runExists bool
	kept      []time.Duration
}

func (s *replayWorkflowStore) KeepCronFire(_ context.Context, _, _ string, ttl time.Duration) error {
	s.kept = append(s.kept, ttl)
	return nil
}

func (s *replayWorkflowStore) CronWorkflowRunExists(context.Context, string, string, string) (bool, error) {
	return s.runExists, nil
}

type taggingWorkflowTrigger struct {
	tags []map[string]string
	err  error
}

func (m *taggingWorkflowTrigger) TriggerWorkflow(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride, tags map[string]string) (*domain.WorkflowRun, error) {
	m.tags = append(m.tags, tags)
	return &domain.WorkflowRun{}, m.err
}

func TestTRIG048_FireKeyComesFromScheduleAndScheduledTime(t *testing.T) {
	t.Parallel()
	nine := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	job := domain.Job{ID: "job-key", ProjectID: "proj-1", Cron: "0 9 * * *", Timezone: "UTC"}

	t.Run("TRIG-048 the key names the schedule and the scheduled time", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "schedule:job-key:2026-06-01T09:00:00Z", cronFireKey(job.ID, nine))
		assert.Equal(t, cronFireKey(job.ID, nine), cronFireKey(job.ID, nine.In(time.FixedZone("x", 3600))))
	})

	t.Run("TRIG-048 a late timer and another scheduler derive the same key", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(job)
		sink := &trigRunSink{}
		for _, delay := range []time.Duration{-200 * time.Millisecond, 0, 7 * time.Second, 3 * time.Minute} {
			cs := NewCronScheduler(context.Background(), st, sink.queue(), nil)
			cs.now = trigFixedClock(nine.Add(delay))
			cs.triggerJob(context.Background(), job)
		}
		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, cronFireKey(job.ID, nine), runs[0].IdempotencyKey)
	})

	t.Run("TRIG-048 a fire that fails before commit is repeated with the same key", func(t *testing.T) {
		t.Parallel()
		defined := job
		defined.UpdatedAt = nine.Add(-time.Hour)
		st := &rollbackCronStore{trigJobStore: trigNewJobStore(defined)}
		var keys []string
		fail := true
		q := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			keys = append(keys, run.IdempotencyKey)
			if fail {
				return errors.New("connection lost")
			}
			return nil
		}}
		cs := NewCronScheduler(context.Background(), st, q, nil)
		cs.now = trigFixedClock(nine)
		cs.triggerJob(context.Background(), defined)
		require.Empty(t, st.cronFireKeys, "the claim rolls back with the run")

		fail = false
		keys = nil
		cs.now = trigFixedClock(nine.Add(time.Minute))
		require.NoError(t, cs.LoadJobs(context.Background()))
		require.NoError(t, cs.LoadJobs(context.Background()))

		assert.Equal(t, []string{cronFireKey(job.ID, nine)}, keys)
	})
}

func TestTRIG026_FireKeyLifetime(t *testing.T) {
	t.Parallel()
	nine := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	cases := []struct {
		name string
		cron string
		want time.Duration
	}{
		{name: "TRIG-026 a frequent schedule keeps its key 25 hours", cron: "* * * * *", want: 25 * time.Hour},
		{name: "TRIG-026 a daily schedule keeps its key 25 hours", cron: "0 9 * * *", want: 25 * time.Hour},
		{name: "TRIG-026 a weekly schedule keeps its latest key until the next one", cron: "0 9 * * 1", want: 7*24*time.Hour + time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var ttl time.Duration
			st := &mockCronStore{tryAcquireCronFireFn: func(_ context.Context, _, _ string, got time.Duration) (bool, error) {
				ttl = got
				return true, nil
			}}
			cs := NewCronScheduler(context.Background(), st, &mockQueue{}, nil)
			cs.now = trigFixedClock(nine) // 2026-06-01 is a Monday.
			cs.triggerJob(context.Background(), domain.Job{ID: "job-ttl", ProjectID: "proj-1", Cron: tc.cron, Timezone: "UTC"})
			assert.Equal(t, tc.want, ttl)
		})
	}
}

func TestCronLastDue(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.June, 1, 9, 17, 30, 0, time.UTC)

	cases := []struct {
		expr string
		want time.Time
	}{
		{expr: "* * * * *", want: time.Date(2026, time.June, 1, 9, 17, 0, 0, time.UTC)},
		{expr: "0 9 * * *", want: time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)},
		{expr: "0 10 * * *", want: time.Date(2026, time.May, 31, 10, 0, 0, 0, time.UTC)},
		{expr: "0 0 1 * *", want: time.Date(2026, time.June, 1, 0, 0, 0, 0, time.UTC)},
		{expr: "* * * 1 *", want: time.Date(2026, time.January, 31, 23, 59, 0, 0, time.UTC)},
		{expr: "0 0 29 2 *", want: time.Date(2024, time.February, 29, 0, 0, 0, 0, time.UTC)},
		{expr: "@every 5m", want: time.Date(2026, time.June, 1, 9, 15, 0, 0, time.UTC)},
		{expr: "0 0 30 2 *"},
	}
	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			t.Parallel()
			schedule := parseCronSchedule(tc.expr, "UTC")
			require.NotNil(t, schedule)
			got := cronLastDue(schedule, now)
			assert.True(t, tc.want.Equal(got), "got %s want %s", got.UTC(), tc.want)
		})
	}

	t.Run("a fire time equal to now counts", func(t *testing.T) {
		t.Parallel()
		at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
		assert.True(t, at.Equal(cronLastDue(parseCronSchedule("0 9 * * *", "UTC"), at)))
	})

	t.Run("TRIG-017 inside a repeated hour the latest time is the first pass", func(t *testing.T) {
		t.Parallel()
		schedule := parseCronSchedule("* 1 * * *", "America/New_York")
		secondPass := time.Date(2026, time.November, 1, 6, 10, 0, 0, time.UTC) // 01:10 EST
		assert.True(t, time.Date(2026, time.November, 1, 5, 59, 0, 0, time.UTC).Equal(cronLastDue(schedule, secondPass)))
		assert.True(t, time.Date(2026, time.November, 2, 6, 0, 0, 0, time.UTC).Equal(schedule.Next(secondPass)),
			"every minute of the repeated hour has already fired")
	})
}

func TestTRIG004_SchedulerFloorsEverySchedules(t *testing.T) {
	t.Parallel()
	t.Run("TRIG-004 a stored every-second schedule fires once a minute", func(t *testing.T) {
		t.Parallel()
		schedule, err := newTrigDSTParser().Parse("@every 1s")
		require.NoError(t, err)
		from := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
		assert.Equal(t, from.Add(time.Minute), schedule.Next(from))
	})
}

func TestCronWorkflowFireReplay(t *testing.T) {
	t.Parallel()
	nine := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	workflow := domain.Workflow{ID: "wf-1", ProjectID: "proj-1", Cron: "0 9 * * *", CronTimezone: "UTC"}

	t.Run("TRIG-048 a workflow fire takes a short claim and keeps it once triggered", func(t *testing.T) {
		t.Parallel()
		var claimed time.Duration
		st := &replayWorkflowStore{mockCronStore: &mockCronStore{
			tryAcquireCronFireFn: func(_ context.Context, _, _ string, ttl time.Duration) (bool, error) {
				claimed = ttl
				return true, nil
			},
		}}
		trigger := &taggingWorkflowTrigger{}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, trigger)
		cs.now = trigFixedClock(nine)
		cs.triggerWorkflow(context.Background(), workflow)

		assert.Equal(t, cronWorkflowFireLease, claimed)
		assert.Equal(t, []time.Duration{25 * time.Hour}, st.kept)
		assert.Equal(t, []map[string]string{{
			"cron_fire_key":     cronFireKey("wf-1", nine),
			"cron_scheduled_at": "2026-06-01T09:00:00Z",
		}}, trigger.tags)
	})

	t.Run("TRIG-048 a replay that finds the run does not trigger a second one", func(t *testing.T) {
		t.Parallel()
		st := &replayWorkflowStore{mockCronStore: &mockCronStore{}, runExists: true}
		trigger := &taggingWorkflowTrigger{}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, trigger)
		cs.now = trigFixedClock(nine)
		cs.triggerWorkflow(context.Background(), workflow)

		assert.Empty(t, trigger.tags)
		assert.Len(t, st.kept, 1)
	})

	t.Run("TRIG-048 a failed trigger keeps only the short claim", func(t *testing.T) {
		t.Parallel()
		st := &replayWorkflowStore{mockCronStore: &mockCronStore{}}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, &taggingWorkflowTrigger{err: errors.New("db down")})
		cs.now = trigFixedClock(nine)
		cs.triggerWorkflow(context.Background(), workflow)

		assert.Empty(t, st.kept)
	})

	t.Run("S2 TRIG-025 a run another scheduler created counts as the fire", func(t *testing.T) {
		t.Parallel()
		st := &replayWorkflowStore{mockCronStore: &mockCronStore{}}
		trigger := &taggingWorkflowTrigger{err: fmt.Errorf("create workflow bootstrap: %w", domain.ErrCronFireAlreadyRun)}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, trigger)
		cs.now = trigFixedClock(nine)
		cs.triggerWorkflow(context.Background(), workflow)

		assert.Equal(t, []time.Duration{25 * time.Hour}, st.kept)
		assert.True(t, nine.Equal(cs.handledThrough(workflow.ID)))
	})

	t.Run("S3 TRIG-042 a run that lost the last place is a skip, not a retry", func(t *testing.T) {
		t.Parallel()
		st := &replayWorkflowStore{mockCronStore: &mockCronStore{}}
		trigger := &taggingWorkflowTrigger{err: fmt.Errorf("create workflow bootstrap: %w", domain.WorkflowRunLimitReached("wf-1", 1))}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, trigger)
		cs.now = trigFixedClock(nine)
		cs.triggerWorkflow(context.Background(), workflow)

		assert.Equal(t, []time.Duration{25 * time.Hour}, st.kept)
	})

	t.Run("TRIG-033 a workflow at its concurrency limit skips the fire for good", func(t *testing.T) {
		t.Parallel()
		st := &replayWorkflowStore{mockCronStore: &mockCronStore{
			countRunningWfRunsFn: func(context.Context, string) (int, error) { return 2, nil },
		}}
		trigger := &taggingWorkflowTrigger{}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, trigger)
		cs.now = trigFixedClock(nine)
		limited := workflow
		limited.MaxConcurrentRuns = 2
		cs.triggerWorkflow(context.Background(), limited)

		assert.Empty(t, trigger.tags)
		assert.Len(t, st.kept, 1)
	})
}

// A workflow fire holds a short lease until its run is known to exist. A load
// that the lease refuses must not take that as proof of a run.
func TestCronWorkflowRefusedFire(t *testing.T) {
	t.Parallel()
	nine := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	workflow := domain.Workflow{
		ID: "wf-lease", ProjectID: "proj-1", Cron: "0 9 * * *", CronTimezone: "UTC",
		UpdatedAt: nine.Add(-time.Hour),
	}

	type lease struct {
		held   bool
		claims int
	}
	setup := func(l *lease) *replayWorkflowStore {
		return &replayWorkflowStore{mockCronStore: &mockCronStore{
			listCronWorkflowsFn: func(context.Context) ([]domain.Workflow, error) {
				return []domain.Workflow{workflow}, nil
			},
			tryAcquireCronFireFn: func(context.Context, string, string, time.Duration) (bool, error) {
				l.claims++
				if l.held {
					return false, nil
				}
				l.held = true
				return true, nil
			},
		}}
	}
	load := func(t *testing.T, cs *CronScheduler, at time.Time) {
		t.Helper()
		cs.now = trigFixedClock(at)
		require.NoError(t, cs.LoadJobs(context.Background()))
	}

	t.Run("S1 TRIG-029 a catch-up that failed once is run when its lease ends", func(t *testing.T) {
		t.Parallel()
		l := &lease{}
		trigger := &taggingWorkflowTrigger{err: errors.New("db down")}
		cs := NewCronScheduler(context.Background(), setup(l), &mockQueue{}, trigger)

		load(t, cs, nine.Add(10*time.Minute))
		require.Len(t, trigger.tags, 1)

		trigger.err = nil
		load(t, cs, nine.Add(11*time.Minute)) // refused by its own lease
		require.Len(t, trigger.tags, 1)

		l.held = false // the lease ran out
		load(t, cs, nine.Add(13*time.Minute))
		assert.Len(t, trigger.tags, 2)
	})

	t.Run("S1 TRIG-029 a refused fire whose run exists is asked about once", func(t *testing.T) {
		t.Parallel()
		l := &lease{held: true}
		st := setup(l)
		st.runExists = true
		trigger := &taggingWorkflowTrigger{}
		cs := NewCronScheduler(context.Background(), st, &mockQueue{}, trigger)

		load(t, cs, nine.Add(10*time.Minute))
		load(t, cs, nine.Add(11*time.Minute))

		assert.Equal(t, 1, l.claims)
		assert.Empty(t, trigger.tags)
	})
}
