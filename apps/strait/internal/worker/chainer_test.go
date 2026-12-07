package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeChainQueue struct {
	mu       sync.Mutex
	due      []store.RunChain
	finished []string
	retried  map[string]time.Duration
}

func (q *fakeChainQueue) ClaimRunChains(context.Context, store.SystemScope, int, time.Duration) ([]store.RunChain, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	due := q.due
	q.due = nil
	return due, nil
}

func (q *fakeChainQueue) FinishRunChain(_ context.Context, _ store.SystemScope, chain store.RunChain) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.finished = append(q.finished, chain.RunID)
	return nil
}

func (q *fakeChainQueue) RetryRunChain(_ context.Context, _ store.SystemScope, chain store.RunChain, backoff time.Duration, _ string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.retried == nil {
		q.retried = map[string]time.Duration{}
	}
	q.retried[chain.RunID] = backoff
	return nil
}

type fakeChainRuns struct {
	run *domain.JobRun
	job *domain.Job
	err error
}

func (s fakeChainRuns) GetRun(context.Context, string) (*domain.JobRun, error) { return s.run, s.err }

func (s fakeChainRuns) GetJob(context.Context, string) (*domain.Job, error) { return s.job, nil }

func (s fakeChainRuns) GetJobAtVersion(context.Context, string, int) (*domain.Job, error) {
	return s.job, nil
}

func TestChainerDrain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	ended := func(state domain.RunStateName) fakeChainRuns {
		return fakeChainRuns{
			run: &domain.JobRun{ID: "run", ProjectID: "proj", JobID: "job", JobVersion: 1, Status: state},
			job: &domain.Job{ID: "job", ProjectID: "proj", Version: 1, OnCompleteTriggerJob: "next"},
		}
	}
	// drain claims one chain of the run, with attempts claims behind it.
	drain := func(t *testing.T, runs fakeChainRuns, enqueuer *mockJobEnqueuer, attempts int) *fakeChainQueue {
		t.Helper()
		chains := &fakeChainQueue{due: []store.RunChain{{RunID: "run", ProjectID: "proj", Generation: 1, Attempts: attempts}}}
		jobs := &mockJobLookup{jobs: map[string]*domain.Job{"proj/next": {ID: "job-next"}}}
		chainer := NewChainer(chains, runs, NewOnCompleteTrigger(nil, nil, jobs, enqueuer, nil), nil)

		claimed, err := chainer.Drain(ctx)

		require.NoError(t, err)
		require.Equal(t, 1, claimed)
		return chains
	}

	t.Run("RUNS-266 what a chain owes is started and the chain is finished", func(t *testing.T) {
		t.Parallel()
		enqueuer := &mockJobEnqueuer{}

		chains := drain(t, ended(domain.RunStateCompleted), enqueuer, 1)

		assert.Len(t, enqueuer.calls, 1)
		assert.Equal(t, []string{"run"}, chains.finished)
		assert.Empty(t, chains.retried)
	})

	t.Run("RUNS-266 a start that fails is tried again after a backoff", func(t *testing.T) {
		t.Parallel()

		chains := drain(t, ended(domain.RunStateCompleted), &mockJobEnqueuer{err: errors.New("no database")}, 3)

		assert.Empty(t, chains.finished)
		assert.Equal(t, map[string]time.Duration{"run": 4 * time.Second}, chains.retried)
	})

	t.Run("RUNS-266 a run that cannot be read is tried again", func(t *testing.T) {
		t.Parallel()

		chains := drain(t, fakeChainRuns{err: errors.New("no database")}, &mockJobEnqueuer{}, 1)

		assert.Empty(t, chains.finished)
		assert.Contains(t, chains.retried, "run")
	})

	for name, refusal := range map[string]error{
		"a refused target":           fmt.Errorf("chain run: %w", domain.ErrChainRefused),
		"a terminal enqueue failure": &queue.TerminalEnqueueError{Reason: "job_not_found"},
	} {
		t.Run("RUNS-236 "+name+" finishes the chain", func(t *testing.T) {
			t.Parallel()

			chains := drain(t, ended(domain.RunStateCompleted), &mockJobEnqueuer{err: refusal}, 1)

			assert.Equal(t, []string{"run"}, chains.finished)
			assert.Empty(t, chains.retried)
		})
	}

	t.Run("RUNS-266 the last attempt that fails gives the chain up", func(t *testing.T) {
		t.Parallel()

		chains := drain(t, ended(domain.RunStateCompleted), &mockJobEnqueuer{err: errors.New("down")}, chainMaxAttempts)

		assert.Equal(t, []string{"run"}, chains.finished)
		assert.Empty(t, chains.retried)
	})

	t.Run("RUNS-266 a chain claimed past its attempts starts nothing", func(t *testing.T) {
		t.Parallel()
		enqueuer := &mockJobEnqueuer{}

		chains := drain(t, ended(domain.RunStateCompleted), enqueuer, chainMaxAttempts+1)

		assert.Empty(t, enqueuer.calls)
		assert.Equal(t, []string{"run"}, chains.finished)
	})

	t.Run("RUNS-266 a run that is not in a final state chains nothing", func(t *testing.T) {
		t.Parallel()
		enqueuer := &mockJobEnqueuer{}

		chains := drain(t, ended(domain.RunStateQueued), enqueuer, 1)

		assert.Empty(t, enqueuer.calls)
		assert.Equal(t, []string{"run"}, chains.finished)
	})
}
