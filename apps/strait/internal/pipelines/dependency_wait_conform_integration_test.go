//go:build integration

package pipelines_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/runs"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
)

func depWaitModel(config string) tracelog.Model {
	return tracelog.Model{
		Spec:   "../../specs/depwait/DepWait.tla",
		Config: "../../specs/depwait/" + config + ".cfg",
	}
}

// depWaitTrace records the runs r1 and r2 of a job that depends on another job, in the names of
// specs/depwait. Each is paired with a run of the other job by its key. What a run is comes from the
// committed rows. What a pass holds in memory comes from the store it calls.
type depWaitTrace struct {
	*timerStack

	t                    *testing.T
	log                  tracelog.Log
	upstream, downstream *domain.Job

	// mu makes each store call and its line one step. Goroutines still take turns between steps.
	mu           sync.Mutex
	seen         map[string]any
	owed, page   []string
	swept        []string
	listed, pass map[string][]string
	crashes      int
	held         map[string]*domain.JobRun
	dependencies map[string]*domain.JobRun
}

func newDepWaitTrace(t *testing.T) *depWaitTrace {
	t.Helper()
	p := &depWaitTrace{
		timerStack: newTimerStack(t), t: t,
		seen:   map[string]any{"r1": "unread", "r2": "unread"},
		listed: map[string][]string{}, pass: map[string][]string{},
		held: map[string]*domain.JobRun{}, dependencies: map[string]*domain.JobRun{},
	}
	ctx := t.Context()
	newJob := func() *domain.Job {
		return testutil.MustCreateJob(t, ctx, p.queries, &testutil.JobOpts{ProjectID: &p.project})
	}
	p.upstream, p.downstream = newJob(), newJob()
	require.NoError(t, p.queries.CreateJobDependency(ctx,
		&domain.JobDependency{JobID: p.downstream.ID, DependsOnJobID: p.upstream.ID, Condition: "completed"}))
	for _, name := range []string{"r1", "r2"} {
		p.dependencies[name] = testutil.BuildRun(p.upstream, &testutil.RunOpts{Status: new(domain.RunStateRunning)})
		p.dependencies[name].IdempotencyKey = name
		p.dependencies[name].StartedAt = new(time.Now())
		require.NoError(t, p.queries.CreateRun(ctx, p.dependencies[name]))
	}
	p.log.See(p.state())
	return p
}

func (p *depWaitTrace) state() tracelog.State {
	p.t.Helper()
	// A step may be the one that stops its own context, so the read does not use it.
	ctx := context.WithoutCancel(p.t.Context())
	met, st, started := map[string]any{}, map[string]any{}, map[string]any{}
	listed, pass := map[string]any{}, map[string]any{}
	for _, name := range []string{"r1", "r2"} {
		var state string
		var ended, hasStarted bool
		require.NoError(p.t, p.db.Pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM runs WHERE definition_id = $1 AND idempotency_key = $3 AND state = 'completed'),
			       COALESCE((SELECT state FROM runs WHERE definition_id = $2 AND idempotency_key = $3), 'none'),
			       COALESCE((SELECT started_at IS NOT NULL FROM runs WHERE definition_id = $2 AND idempotency_key = $3), false)`,
			p.upstream.ID, p.downstream.ID, name).Scan(&ended, &state, &hasStarted))
		met[name], st[name], started[name] = ended, state, hasStarted
		listed[name], pass[name] = names(p.listed[name]), names(p.pass[name])
	}
	return tracelog.State{
		"met": met, "st": st, "started": started, "seen": map[string]any{"r1": p.seen["r1"], "r2": p.seen["r2"]},
		"owed": names(p.owed), "listed": listed, "pass": pass, "page": names(p.page), "swept": names(p.swept), "crashes": p.crashes,
	}
}

func names(of []string) []string { return append([]string{}, of...) }

func without(from []string, name string) []string {
	return slices.DeleteFunc(slices.Clone(from), func(s string) bool { return s == name })
}

// record writes a line. The caller holds mu, or no other goroutine runs.
func (p *depWaitTrace) record(action string, params ...any) {
	p.t.Helper()
	state := p.state()
	assert.NoError(p.t, p.log.Do(action, func() (tracelog.State, error) { return state, nil }, params...))
}

// readGate asks the store whether the dependency of the run is met, as holdWhileUnmet of internal/rest
// does before a trigger, and keeps the run as that leaves it.
func (p *depWaitTrace) readGate(name string) {
	p.t.Helper()
	run := testutil.BuildRun(p.downstream, &testutil.RunOpts{Status: new(domain.RunStateQueued)})
	run.IdempotencyKey = name
	met, err := p.queries.AreJobDependenciesSatisfied(p.t.Context(), run)
	require.NoError(p.t, err)
	p.seen[name] = "met"
	if !met {
		run.Status, p.seen[name] = domain.RunStateWaiting, "unmet"
	}
	p.held[name] = run
	p.record("TriggerRead", name)
}

func (p *depWaitTrace) writeRun(name string) {
	p.t.Helper()
	_, err := runs.NewTriggerer(p.queries, p.queue).Trigger(p.t.Context(), runs.TriggerRequest{Run: p.held[name]})
	require.NoError(p.t, err)
	p.record("TriggerWrite", name)
}

func (p *depWaitTrace) trigger(names ...string) {
	p.t.Helper()
	for _, name := range names {
		p.readGate(name)
		p.writeRun(name)
	}
}

// endDependency commits the end of the run that name depends on, and reports nothing.
func (p *depWaitTrace) endDependency(name string) {
	p.t.Helper()
	run := p.dependencies[name]
	require.NoError(p.t, p.queries.UpdateRunStatus(p.t.Context(), run.ID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now()}))
	run.Status = domain.RunStateCompleted
	p.owed = append(p.owed, name)
	p.record("DepEnds", name)
}

// startAndWait starts the queued run and has it open a wait, as a claim and the job do.
func (p *depWaitTrace) startAndWait(name string) {
	p.t.Helper()
	id := p.held[name].ID
	require.NoError(p.t, p.queries.UpdateRunStatus(p.t.Context(), id, domain.RunStateQueued, domain.RunStateRunning,
		map[string]any{"started_at": time.Now()}))
	p.record("Start", name)
	require.NoError(p.t, p.queries.UpdateRunStatus(p.t.Context(), id, domain.RunStateRunning, domain.RunStateWaiting, nil))
	p.record("OpensWait", name)
}

// crash records that the process stopped: what its passes held in memory is gone.
func (p *depWaitTrace) crash() {
	p.t.Helper()
	p.crashes++
	p.owed, p.page, p.swept = nil, nil, nil
	p.listed, p.pass = map[string][]string{}, map[string][]string{}
	p.record("Crash")
}

func (p *depWaitTrace) nameOf(runID string) string {
	for name, run := range p.held {
		if run.ID == runID {
			return name
		}
	}
	return runID
}

// passStore is the store of one release pass. It records each call and lists one run where the code
// asks for 1000, as DepWait.cfg does.
type passStore struct {
	*store.Queries

	p *depWaitTrace
	// dependency is the run whose end the pass follows. The sweep has none.
	dependency string
	// beforeWrite, when set, runs between the decision on a run and its write.
	beforeWrite func()
}

func (s passStore) ListWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, _ int) ([]domain.JobRun, error) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	found, err := s.Queries.ListWaitingRunsByJobIDs(ctx, jobIDs, 1)
	if err == nil {
		s.p.owed = without(s.p.owed, s.dependency)
		for i := range found {
			s.p.listed[s.dependency] = append(s.p.listed[s.dependency], s.p.nameOf(found[i].ID))
		}
		s.p.record("ReleaseList", s.dependency)
	}
	return found, err
}

func (s passStore) ListRunsWithSatisfiedDependencies(ctx context.Context, listed []domain.JobRun) ([]string, error) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	met, err := s.Queries.ListRunsWithSatisfiedDependencies(ctx, listed)
	if err == nil && len(listed) > 0 {
		delete(s.p.listed, s.dependency)
		for _, id := range met {
			s.p.pass[s.dependency] = append(s.p.pass[s.dependency], s.p.nameOf(id))
		}
		s.p.record("ReleaseCheck", s.dependency)
	}
	return met, err
}

func (s passStore) ListHeldRuns(ctx context.Context, system store.SystemScope, after *store.HeldRunCursor, limit int) ([]domain.JobRun, error) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	found, err := s.Queries.ListHeldRuns(ctx, system, after, limit)
	if err == nil && len(found) > 0 {
		for i := range found {
			s.p.page = append(s.p.page, s.p.nameOf(found[i].ID))
		}
		s.p.record("SweepList")
	}
	return found, err
}

func (s passStore) AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	met, err := s.Queries.AreJobDependenciesSatisfied(ctx, run)
	if err == nil {
		name := s.p.nameOf(run.ID)
		s.p.page = without(s.p.page, name)
		if met {
			s.p.swept = append(s.p.swept, name)
		}
		s.p.record("SweepCheck", name)
	}
	return met, err
}

func (s passStore) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	if s.beforeWrite != nil {
		s.beforeWrite()
	}
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	err := s.Queries.UpdateRunStatus(ctx, id, from, to, fields)
	if ctx.Err() != nil {
		return err
	}
	name := s.p.nameOf(id)
	if s.dependency == "" {
		s.p.swept = without(s.p.swept, name)
		s.p.record("SweepWrite", name)
		return err
	}
	s.p.pass[s.dependency] = without(s.p.pass[s.dependency], name)
	s.p.record("ReleaseWrite", s.dependency, name)
	return err
}

// release is the pass after the end of the run that name depends on. beforeWrite may be nil.
func (p *depWaitTrace) release(ctx context.Context, name string, beforeWrite func()) error {
	callback := pipelines.NewStepCallback(
		passStore{Queries: p.queries, p: p, dependency: name, beforeWrite: beforeWrite}, nil, slog.New(slog.DiscardHandler))
	return callback.OnJobRunTerminal(ctx, p.dependencies[name])
}

// sweep is one pass of a new leader of the sweep. beforeWrite may be nil.
func (p *depWaitTrace) sweep(beforeWrite func()) error {
	_, err := scheduler.NewDependencyRelease(passStore{Queries: p.queries, p: p, beforeWrite: beforeWrite},
		scheduler.DependencyReleaseConfig{Logger: slog.New(slog.DiscardHandler)}).
		WithAdvisoryLocker(p.queries).RunOnce(p.t.Context())
	return err
}

func (p *depWaitTrace) requireState(name string, want domain.RunStateName) {
	p.t.Helper()
	require.Equal(p.t, want, p.runState(p.t, p.held[name].ID), name)
}

// TestConform_DepWaitModel has the checker say whether specs/depwait allows what the release of held
// runs did on PostgreSQL.
func TestConform_DepWaitModel(t *testing.T) {
	t.Run("TOOL-304 a run stored after the pass of its dependency waits for the sweep", func(t *testing.T) {
		p := newDepWaitTrace(t)
		p.readGate("r1")
		p.endDependency("r1")
		require.NoError(t, p.release(t.Context(), "r1", nil))
		p.writeRun("r1")
		p.requireState("r1", domain.RunStateWaiting)
		p.trigger("r2")
		p.requireState("r2", domain.RunStateWaiting)
		require.NoError(t, p.sweep(nil))
		p.requireState("r1", domain.RunStateQueued)
		p.requireState("r2", domain.RunStateWaiting)

		tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
		tracelog.Refused(t, &p.log, depWaitModel("DepWaitBrokenNoSweepTriggerRace"))
		// A sweep that queues the run whose dependency has not ended.
		early := p.log.WithLast(1, func(s tracelog.State) { s["st"] = map[string]any{"r1": "queued", "r2": "queued"} })
		tracelog.Refused(t, early, depWaitModel("DepWait"))
	})

	t.Run("TOOL-304 an older held run hides a newer one from the pass", func(t *testing.T) {
		p := newDepWaitTrace(t)
		p.trigger("r1", "r2")
		p.endDependency("r2")
		require.NoError(t, p.release(t.Context(), "r2", nil))
		p.requireState("r2", domain.RunStateWaiting)
		require.NoError(t, p.sweep(nil))
		p.requireState("r2", domain.RunStateQueued)
		p.endDependency("r1")
		require.NoError(t, p.release(t.Context(), "r1", nil))
		p.requireState("r1", domain.RunStateQueued)

		tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
	})

	t.Run("TOOL-304 a run that started and waits for something else is not queued by a late pass", func(t *testing.T) {
		p := newDepWaitTrace(t)
		p.trigger("r1")
		p.endDependency("r1")
		require.NoError(t, p.release(t.Context(), "r1", func() {
			require.NoError(t, p.sweep(nil))
			p.startAndWait("r1")
		}))
		p.requireState("r1", domain.RunStateWaiting)
		// Neither pass lists it now.
		p.endDependency("r2")
		require.NoError(t, p.release(t.Context(), "r2", nil))
		require.NoError(t, p.sweep(nil))
		p.requireState("r1", domain.RunStateWaiting)

		tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
		// A write that does not ask whether the run has started.
		late := p.log.Until("ReleaseWrite").WithLast(1, func(s tracelog.State) { s["st"] = map[string]any{"r1": "queued", "r2": "none"} })
		tracelog.Refused(t, late, depWaitModel("DepWait"))
	})

	t.Run("TOOL-304 a run that started and waits for something else is not queued by a late sweep", func(t *testing.T) {
		p := newDepWaitTrace(t)
		p.trigger("r1")
		p.endDependency("r1")
		require.NoError(t, p.sweep(func() {
			require.NoError(t, p.release(t.Context(), "r1", nil))
			p.startAndWait("r1")
		}))
		p.requireState("r1", domain.RunStateWaiting)

		tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
	})

	t.Run("TOOL-304 the process stops before the pass", func(t *testing.T) {
		p := newDepWaitTrace(t)
		p.trigger("r1")
		p.endDependency("r1")
		p.crash()
		require.NoError(t, p.sweep(nil))
		p.requireState("r1", domain.RunStateQueued)

		tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
	})

	t.Run("TOOL-304 the process stops between the check of the pass and its write", func(t *testing.T) {
		p := newDepWaitTrace(t)
		p.trigger("r1")
		p.endDependency("r1")
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		// The pass logs the write that its stopped context refuses, and returns.
		_ = p.release(ctx, "r1", stop)
		p.requireState("r1", domain.RunStateWaiting)
		p.crash()
		require.NoError(t, p.sweep(nil))
		p.requireState("r1", domain.RunStateQueued)

		tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
	})

	for round := range 3 {
		t.Run(fmt.Sprintf("TOOL-304 two passes and the sweep run at the same time, round %d", round+1), func(t *testing.T) {
			p := newDepWaitTrace(t)
			p.trigger("r1", "r2")
			p.endDependency("r1")
			p.endDependency("r2")
			g := tasks.New(t)
			var errs [3]error
			g.Go(func() { errs[0] = p.release(t.Context(), "r1", nil) })
			g.Go(func() { errs[1] = p.release(t.Context(), "r2", nil) })
			g.Go(func() { errs[2] = p.sweep(nil) })
			g.Wait()
			for _, err := range errs {
				require.NoError(t, err)
			}
			p.requireState("r1", domain.RunStateQueued)
			p.requireState("r2", domain.RunStateQueued)

			tracelog.Conform(t, &p.log, depWaitModel("DepWait"))
		})
	}
}
