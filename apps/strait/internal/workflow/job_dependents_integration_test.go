//go:build integration

package workflow_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dependentsStack is a callback that remembers which jobs have no dependents,
// listening for new dependencies, over a pool that counts its statements.
type dependentsStack struct {
	*timerStack
	counter *testutil.RoundTrips
	cached  *workflow.StepCallback
}

func newDependentsStack(t *testing.T) *dependentsStack {
	t.Helper()
	s := &dependentsStack{timerStack: newTimerStack(t), counter: &testutil.RoundTrips{ScopedOnly: true}}
	pool, err := s.db.TracedPool(context.Background(), s.counter)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	logger := slog.New(slog.DiscardHandler)
	s.cached = workflow.NewStepCallback(store.New(pool), s.engine, logger).WithJobDependentsCache()

	ctx, cancel := context.WithCancel(context.Background())
	var wg conc.WaitGroup
	wg.Go(func() { s.cached.ListenForJobDependencies(ctx, s.db.Pool.Config().ConnString()) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return s
}

func (s *dependentsStack) finishedRun(t *testing.T, job *domain.Job) *domain.JobRun {
	t.Helper()
	return testutil.MustCreateRun(t, context.Background(), s.queries, job,
		&testutil.RunOpts{Status: new(domain.RunStateCompleted)})
}

// queries returns how many statements the callback ran for the end of run.
func (s *dependentsStack) queriesFor(t *testing.T, run *domain.JobRun) int64 {
	t.Helper()
	s.counter.Reset()
	require.NoError(t, s.cached.OnJobRunTerminal(s.counter.Scope(context.Background()), run))
	return s.counter.Count()
}

func (s *dependentsStack) runState(t *testing.T, runID string) domain.RunStateName {
	t.Helper()
	run, err := s.queries.GetRun(context.Background(), runID)
	require.NoError(t, err)
	return run.Status
}

func TestJobDependentsCache(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-096 a finished run of a job nothing depends on stops costing a query", func(t *testing.T) {
		s := newDependentsStack(t)
		job := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
		run := s.finishedRun(t, job)

		// The cache is used once the listener is connected.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Zero(c, s.queriesFor(t, run))
		}, 10*time.Second, 20*time.Millisecond)
	})

	t.Run("PIPE-096 a dependency added later releases the run that waits for it", func(t *testing.T) {
		s := newDependentsStack(t)
		upstream := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
		downstream := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
		done := s.finishedRun(t, upstream)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Zero(c, s.queriesFor(t, done))
		}, 10*time.Second, 20*time.Millisecond)

		// A completion the cache skipped while the new dependency was on its way
		// is made up for when it arrives.
		waiting := testutil.MustCreateRun(t, ctx, s.queries, downstream,
			&testutil.RunOpts{Status: new(domain.RunStateWaiting)})
		require.NoError(t, s.queries.CreateJobDependency(ctx,
			&domain.JobDependency{JobID: downstream.ID, DependsOnJobID: upstream.ID}))

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, domain.RunStateQueued, s.runState(t, waiting.ID))
		}, 10*time.Second, 20*time.Millisecond)
		assert.Positive(t, s.queriesFor(t, done), "the job has a dependent now, so it is looked up again")
	})

	t.Run("PIPE-096 a callback sharing the cache is answered by the same listener", func(t *testing.T) {
		s := newDependentsStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		sharer := workflow.NewStepCallback(store.New(pool), s.engine, slog.New(slog.DiscardHandler)).
			ShareJobDependentsCache(s.cached)
		run := s.finishedRun(t, testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}))

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			counter.Reset()
			require.NoError(t, sharer.OnJobRunTerminal(counter.Scope(ctx), run))
			assert.Zero(c, counter.Count())
		}, 10*time.Second, 20*time.Millisecond)
		assert.Zero(t, s.queriesFor(t, run), "what one callback learns answers the other")
	})

	t.Run("PIPE-096 without a listener every finished run is looked up", func(t *testing.T) {
		s := newTimerStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		callback := workflow.NewStepCallback(store.New(pool), s.engine, slog.New(slog.DiscardHandler)).WithJobDependentsCache()
		run := testutil.MustCreateRun(t, ctx, s.queries,
			testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}),
			&testutil.RunOpts{Status: new(domain.RunStateCompleted)})

		for range 2 {
			counter.Reset()
			require.NoError(t, callback.OnJobRunTerminal(counter.Scope(ctx), run))
			assert.Positive(t, counter.Count())
		}
	})
}
