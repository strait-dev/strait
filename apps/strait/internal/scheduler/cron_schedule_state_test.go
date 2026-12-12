//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// trigJobStore is a cron store whose job definition can change between the last
// reload and a fire, like the jobs table does. ListCronJobs mirrors the
// production filter: enabled, not paused, and a non-empty cron.
type trigJobStore struct {
	*mockCronStore

	mu      sync.Mutex
	job     domain.Job
	deleted bool
	listErr error
}

func (s *trigJobStore) set(fn func(*domain.Job)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(&s.job)
}

func (s *trigJobStore) remove() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = true
}

// list returns the job while its schedule is active, as the schedules table does.
func (s *trigJobStore) list(context.Context) ([]domain.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	if s.deleted || !s.job.Enabled || s.job.Paused || s.job.Cron == "" {
		return nil, nil
	}
	return []domain.Job{s.job}, nil
}

type trigRunSink struct {
	mu   sync.Mutex
	runs []domain.JobRun
}

func (r *trigRunSink) queue() *mockQueue {
	return &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.runs = append(r.runs, *run)
		return nil
	}}
}

func (r *trigRunSink) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.runs)
}

func (r *trigRunSink) snapshot() []domain.JobRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]domain.JobRun(nil), r.runs...)
}

//nolint:gocritic // the store takes its own copy of the job and enables it
func trigNewJobStore(job domain.Job) *trigJobStore {
	job.Enabled = true
	st := &trigJobStore{mockCronStore: &mockCronStore{}, job: job}
	st.listCronJobsFn = st.list
	return st
}

func TestTRIG008_UpdateRacesFire(t *testing.T) {
	t.Parallel()
	fireAt := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	oldDef := domain.Job{ID: "job-race", ProjectID: "proj-1", Cron: "0 9 * * *", Version: 1}
	newDef := domain.Job{ID: "job-race", ProjectID: "proj-1", Cron: "0 9 * * *", Version: 2, Tags: map[string]string{"edition": "new"}}

	t.Run("TRIG-008 an update landing at the fire moment still yields exactly one run", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(oldDef)
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, fireAt)

		// Sixteen leader passes, as after a handover, while the definition flips.
		wg := conc.NewWaitGroup()
		for range 16 {
			wg.Go(func() {
				_, err := cs.FireDue(context.Background())
				assert.NoError(t, err)
			})
		}
		wg.Go(func() {
			for i := range 20 {
				st.set(func(j *domain.Job) {
					if i%2 == 0 {
						*j = newDef
					} else {
						*j = oldDef
					}
					j.Enabled = true
				})
			}
		})
		wg.Wait()

		runs := sink.snapshot()
		require.Len(t, runs, 1, "the fire key admits exactly one run for the minute")
		assert.Contains(t, []int{1, 2}, runs[0].JobVersion, "the run uses the old or the new definition")
		assert.Equal(t, cronFireKey("job-race", fireAt), runs[0].IdempotencyKey)
	})

	t.Run("TRIG-008 an update that lands before the fire is used by the fire", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(newDef)
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, fireAt)

		// The row is armed with the old definition; the update lands before the
		// leader takes it.
		st.set(func(j *domain.Job) { *j = oldDef; j.Enabled = true })
		setClock(cs, fireAt.Add(-time.Hour))
		fireDue(t, cs)
		st.set(func(j *domain.Job) { *j = newDef; j.Enabled = true })
		setClock(cs, fireAt)
		fireDue(t, cs)

		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, 2, runs[0].JobVersion)
		assert.Equal(t, map[string]string{"edition": "new"}, runs[0].Tags)
	})

	t.Run("TRIG-008 the old and the new definition of one job share a fire key", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(newDef)
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, fireAt)

		cs.triggerJob(context.Background(), oldDef)
		cs.triggerJob(context.Background(), newDef)

		assert.Equal(t, 1, sink.count())
	})
}

// trigDueTicks runs one leader pass at each of several minutes.
func trigDueTicks(t *testing.T, cs *CronScheduler, start time.Time, ticks int) {
	t.Helper()
	for i := range ticks {
		setClock(cs, start.Add(time.Duration(i)*time.Minute))
		fireDue(t, cs)
	}
}

func TestTRIG009_PausedScheduleDoesNotFire(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	base := domain.Job{ID: "job-paused", ProjectID: "proj-1", Cron: "* * * * *"}

	t.Run("TRIG-009 no run is made over several due times while paused", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(base)
		st.set(func(j *domain.Job) { j.Paused = true })
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)

		trigDueTicks(t, cs, start, 6)

		assert.Zero(t, sink.count())
		_, armed := st.schedule("job-paused")
		assert.False(t, armed, "a paused schedule has no row to fire")
		assert.Empty(t, st.cronFireKeys, "no fire key is claimed, so the schedule's last fire is unchanged")
	})

	t.Run("TRIG-009 a schedule armed before the pause does not fire after it", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(base)
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, start.Add(-30*time.Second))
		fireDue(t, cs)
		_, armed := st.schedule("job-paused")
		require.True(t, armed)

		st.set(func(j *domain.Job) { j.Paused = true })
		trigDueTicks(t, cs, start, 2)

		assert.Zero(t, sink.count())
		assert.Empty(t, st.cronFireKeys)
	})

	t.Run("TRIG-009 pausing twice leaves the schedule paused and fire-free", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(base)
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)

		for range 2 {
			st.set(func(j *domain.Job) { j.Paused = true })
		}
		trigDueTicks(t, cs, start, 3)

		assert.Zero(t, sink.count())
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestTRIG010_ResumeDoesNotReplayMissedFires(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	st := trigNewJobStore(domain.Job{ID: "job-resume", ProjectID: "proj-1", Cron: "*/5 * * * *"})
	st.set(func(j *domain.Job) { j.Paused = true })
	sink := &trigRunSink{}
	cs := NewCronScheduler(st, sink.queue(), nil)

	// Several due times pass while paused.
	trigDueTicks(t, cs, start, 12)
	require.Zero(t, sink.count())

	t.Run("TRIG-010 resume arms the next match after now and replays nothing", func(t *testing.T) {
		resumeAt := start.Add(13 * time.Minute) // 09:13
		st.set(func(j *domain.Job) { j.Paused = false })
		setClock(cs, resumeAt)
		fireDue(t, cs)

		row, armed := st.schedule("job-resume")
		require.True(t, armed)
		assert.Equal(t, time.Date(2026, time.June, 1, 9, 15, 0, 0, time.UTC), row.next.UTC(),
			"the next fire is the next match after resume, not a missed one")
		assert.Zero(t, sink.count(), "arming the resumed schedule starts no catch-up run")
	})

	t.Run("TRIG-010 the first fire after resume is a single normal run", func(t *testing.T) {
		setClock(cs, time.Date(2026, time.June, 1, 9, 15, 0, 0, time.UTC))
		fireDue(t, cs)
		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, domain.TriggerCron, runs[0].TriggeredBy)
		assert.Equal(t, cronFireKey("job-resume", time.Date(2026, time.June, 1, 9, 15, 0, 0, time.UTC)), runs[0].IdempotencyKey)
	})
}

func TestTRIG011_PauseWithRunInFlight(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	newScheduler := func(policy domain.CronOverlapPolicy) (*CronScheduler, *trigJobStore, *trigRunSink, *int) {
		st := trigNewJobStore(domain.Job{ID: "job-inflight", ProjectID: "proj-1", Cron: "* * * * *", CronOverlapPolicy: policy})
		canceled := 0
		st.cancelReplacedFn = func(context.Context, string, string, string) ([]store.CanceledRun, error) {
			canceled++
			return nil, nil
		}
		st.countActiveRunsForJobFn = func(context.Context, string) (int, error) { return 1, nil }
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		return cs, st, sink, &canceled
	}

	t.Run("TRIG-011 pausing leaves the running run alone and starts no new run", func(t *testing.T) {
		t.Parallel()
		for _, policy := range []domain.CronOverlapPolicy{domain.OverlapPolicyAllow, domain.OverlapPolicySkip, domain.OverlapPolicyCancelRunning} {
			cs, st, sink, canceled := newScheduler(policy)
			st.set(func(j *domain.Job) { j.Paused = true })
			trigDueTicks(t, cs, start, 4)
			assert.Zero(t, sink.count(), "policy %q", policy)
			assert.Zero(t, *canceled, "policy %q must not cancel the running run on pause", policy)
		}
	})

	t.Run("TRIG-011 resuming does not cancel or duplicate the running run", func(t *testing.T) {
		t.Parallel()
		cs, st, sink, canceled := newScheduler(domain.OverlapPolicySkip)
		st.set(func(j *domain.Job) { j.Paused = true })
		trigDueTicks(t, cs, start, 2)
		st.set(func(j *domain.Job) { j.Paused = false })
		trigDueTicks(t, cs, start.Add(2*time.Minute), 2)

		assert.Zero(t, *canceled)
		assert.Zero(t, sink.count(), "skip policy still sees the running run after resume")
	})
}

func TestTRIG012_DeleteWithRunsInFlight(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	t.Run("TRIG-012 a deleted schedule makes no later fire and cancels nothing", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(domain.Job{ID: "job-del", ProjectID: "proj-1", Cron: "* * * * *", CronOverlapPolicy: domain.OverlapPolicyCancelRunning})
		canceled := 0
		st.cancelReplacedFn = func(context.Context, string, string, string) ([]store.CanceledRun, error) {
			canceled++
			return nil, nil
		}
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, start.Add(-30*time.Second))
		fireDue(t, cs)

		st.remove()
		trigDueTicks(t, cs, start, 3)

		assert.Zero(t, sink.count())
		assert.Zero(t, canceled, "existing runs continue")
		assert.Empty(t, st.cronFireKeys)
		_, armed := st.schedule("job-del")
		assert.False(t, armed, "a deleted schedule has no row")
	})

	for name, change := range map[string]func(*domain.Job){
		"TRIG-012 clearing the cron stops fires without touching running runs": func(j *domain.Job) { j.Cron = "" },
		"TRIG-012 a job disabled after its schedule was armed does not fire":   func(j *domain.Job) { j.Enabled = false },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := trigNewJobStore(domain.Job{ID: "job-off", ProjectID: "proj-1", Cron: "* * * * *"})
			sink := &trigRunSink{}
			cs := NewCronScheduler(st, sink.queue(), nil)
			setClock(cs, start.Add(-30*time.Second))
			fireDue(t, cs)

			st.set(change)
			trigDueTicks(t, cs, start, 2)

			assert.Zero(t, sink.count())
		})
	}

	t.Run("TRIG-013 a failed read of the due schedules keeps the due fire", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(domain.Job{ID: "job-blip", ProjectID: "proj-1", Cron: "* * * * *"})
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, start.Add(-30*time.Second))
		fireDue(t, cs)

		st.listErr = errors.New("connection reset")
		setClock(cs, start)
		_, err := cs.FireDue(context.Background())
		require.ErrorContains(t, err, "connection reset")

		st.listErr = nil
		setClock(cs, start.Add(time.Second))
		fireDue(t, cs)

		assert.Equal(t, 1, sink.count(), "a store blip must not drop a due fire")
	})
}

func TestTRIG012_DeletedWorkflowScheduleDoesNotFire(t *testing.T) {
	t.Parallel()
	t.Run("TRIG-012 a workflow deleted after its schedule was armed does not fire", func(t *testing.T) {
		t.Parallel()
		start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
		deleted := false
		st := &mockCronStore{listCronWorkflowsFn: func(context.Context) ([]domain.Workflow, error) {
			if deleted {
				return nil, nil
			}
			return []domain.Workflow{{ID: "wf-del", ProjectID: "proj-1", Cron: "* * * * *"}}, nil
		}}
		triggered := 0
		trigger := &mockWorkflowTrigger{triggerWorkflowFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.WorkflowRun, error) {
			triggered++
			return nil, nil
		}}
		cs := NewCronScheduler(st, &mockQueue{}, trigger)
		setClock(cs, start.Add(-30*time.Second))
		fireDue(t, cs)

		deleted = true
		trigDueTicks(t, cs, start, 2)

		assert.Zero(t, triggered)
		assert.Empty(t, st.cronFireKeys)
	})
}

func TestTRIG015_FiresStayInTheOwnerProject(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	t.Run("TRIG-015 a fire creates its run only in the owner project", func(t *testing.T) {
		t.Parallel()
		st := trigNewJobStore(domain.Job{ID: "job-own", ProjectID: "proj-owner", Cron: "* * * * *"})
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, start)

		cs.triggerJob(context.Background(), st.job)

		runs := sink.snapshot()
		require.Len(t, runs, 1)
		assert.Equal(t, "proj-owner", runs[0].ProjectID)
		assert.Equal(t, "job-own", runs[0].JobID)
	})

	t.Run("TRIG-015 two projects with the same job id keep separate fire keys", func(t *testing.T) {
		t.Parallel()
		st := &mockCronStore{}
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, start)

		cs.triggerJob(context.Background(), domain.Job{ID: "job-shared", ProjectID: "proj-a", Cron: "* * * * *"})
		cs.triggerJob(context.Background(), domain.Job{ID: "job-shared", ProjectID: "proj-b", Cron: "* * * * *"})

		runs := sink.snapshot()
		require.Len(t, runs, 2)
		assert.NotEqual(t, runs[0].ProjectID, runs[1].ProjectID)
	})
}

func TestTRIG038_SkipPolicyCountFailure(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	job := domain.Job{ID: "job-skip", ProjectID: "proj-1", Cron: "* * * * *", CronOverlapPolicy: domain.OverlapPolicySkip}

	run := func(active int, countErr error, minute int) int {
		st := &mockCronStore{countActiveRunsForJobFn: func(context.Context, string) (int, error) { return active, countErr }}
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)
		setClock(cs, start.Add(time.Duration(minute)*time.Minute))
		cs.triggerJob(context.Background(), job)
		return sink.count()
	}

	t.Run("TRIG-038 an active run skips the fire", func(t *testing.T) {
		t.Parallel()
		assert.Zero(t, run(1, nil, 0))
	})

	t.Run("TRIG-038 no active run starts the run", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 1, run(0, nil, 0))
	})

	t.Run("TRIG-038 a failed count aborts the fire and the next minute fires normally", func(t *testing.T) {
		t.Parallel()
		st := &mockCronStore{}
		failing := true
		st.countActiveRunsForJobFn = func(context.Context, string) (int, error) {
			if failing {
				return 0, errors.New("count failed")
			}
			return 0, nil
		}
		sink := &trigRunSink{}
		cs := NewCronScheduler(st, sink.queue(), nil)

		setClock(cs, start)
		cs.triggerJob(context.Background(), job)
		require.Zero(t, sink.count(), "the skip policy fails closed: no run when the count is unknown")

		failing = false
		setClock(cs, start.Add(time.Minute))
		cs.triggerJob(context.Background(), job)
		require.Equal(t, 1, sink.count())
	})
}

// Not parallel: it reads the process wide logger.
//
//nolint:paralleltest // swaps the default logger
func TestTRIG038_SkippedFireIsLogged(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	st := &mockCronStore{countActiveRunsForJobFn: func(context.Context, string) (int, error) { return 1, nil }}
	sink := &trigRunSink{}
	cs := NewCronScheduler(st, sink.queue(), nil)
	setClock(cs, time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC))

	t.Run("TRIG-038 a skipped fire is logged with its job", func(t *testing.T) {
		cs.triggerJob(context.Background(), domain.Job{
			ID: "job-skip-logged", ProjectID: "proj-1", Cron: "* * * * *", CronOverlapPolicy: domain.OverlapPolicySkip,
		})

		require.Zero(t, sink.count())
		assert.Contains(t, logs.String(), "skipping cron fire")
		assert.Contains(t, logs.String(), "job_id=job-skip-logged")
	})
}
