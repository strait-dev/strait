package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeChainStore struct {
	mu       sync.Mutex
	due      []store.RunChain
	retried  map[string]retryCall
	gaveUp   map[string]bool
	claimErr error
	stats    store.RunChainStats
	claims   int
	statRead int
}

type retryCall struct {
	backoff     time.Duration
	reason      string
	maxAttempts int
}

func (f *fakeChainStore) ClaimRunChains(_ context.Context, _ store.SystemScope, limit int, _ time.Duration) ([]store.RunChain, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims++
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	n := min(limit, len(f.due))
	claimed := f.due[:n]
	f.due = f.due[n:]
	return claimed, nil
}

func (f *fakeChainStore) RetryRunChain(_ context.Context, _ store.SystemScope, runID string, backoff time.Duration, reason string, maxAttempts int) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.retried == nil {
		f.retried = map[string]retryCall{}
	}
	f.retried[runID] = retryCall{backoff: backoff, reason: reason, maxAttempts: maxAttempts}
	return f.gaveUp[runID], nil
}

func (f *fakeChainStore) RunChainStats(context.Context, store.SystemScope) (store.RunChainStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statRead++
	return f.stats, nil
}

type fakeStarter struct {
	mu      sync.Mutex
	started []string
	fail    map[string]error
}

func (s *fakeStarter) ChainRun(_ context.Context, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail[runID]; err != nil {
		return err
	}
	s.started = append(s.started, runID)
	return nil
}

type unelectedLocker struct{ AdvisoryLocker }

func (unelectedLocker) RunWithAdvisoryLock(context.Context, int64, func(context.Context) error) (bool, error) {
	return false, nil
}

func TestChainRelay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("RUNS-236 the relay starts the chain of every claimed record", func(t *testing.T) {
		t.Parallel()
		s := &fakeChainStore{due: []store.RunChain{{RunID: "a", Attempts: 1}, {RunID: "b", Attempts: 1}, {RunID: "c", Attempts: 1}}}
		starter := &fakeStarter{}
		require.NoError(t, NewChainRelay(s, starter, ChainRelayConfig{}).RunOnce(ctx))
		assert.ElementsMatch(t, []string{"a", "b", "c"}, starter.started)
		assert.Empty(t, s.retried, "a chain that started is deleted by the start, not retried")
	})

	t.Run("RUNS-236 a chain that could not start goes back with a growing backoff", func(t *testing.T) {
		t.Parallel()
		s := &fakeChainStore{due: []store.RunChain{{RunID: "first", Attempts: 1}, {RunID: "third", Attempts: 3}, {RunID: "late", Attempts: 30}, {RunID: "fine", Attempts: 1}}}
		starter := &fakeStarter{fail: map[string]error{
			"first": errors.New("queue is full"), "third": errors.New("queue is full"), "late": errors.New("queue is full"),
		}}
		require.NoError(t, NewChainRelay(s, starter, ChainRelayConfig{MaxAttempts: 7}).RunOnce(ctx))

		assert.Equal(t, []string{"fine"}, starter.started)
		assert.Equal(t, 10*time.Second, s.retried["first"].backoff)
		assert.Equal(t, 40*time.Second, s.retried["third"].backoff)
		assert.Equal(t, 5*time.Minute, s.retried["late"].backoff, "the backoff stops growing at five minutes")
		for id, call := range s.retried {
			assert.Equal(t, "start_failed", call.reason, id)
			assert.Equal(t, 7, call.maxAttempts, id)
		}
	})

	t.Run("RUNS-236 a record that is given up on is reported and not tried again by this pass", func(t *testing.T) {
		t.Parallel()
		s := &fakeChainStore{
			due:    []store.RunChain{{RunID: "stuck", Attempts: 10}},
			gaveUp: map[string]bool{"stuck": true},
			stats:  store.RunChainStats{Failed: 1},
		}
		starter := &fakeStarter{fail: map[string]error{"stuck": errors.New("workflow engine is down")}}
		require.NoError(t, NewChainRelay(s, starter, ChainRelayConfig{}).RunOnce(ctx))
		assert.Contains(t, s.retried, "stuck")
	})

	t.Run("RUNS-236 a pass claims at most its batch", func(t *testing.T) {
		t.Parallel()
		due := make([]store.RunChain, 0, 30)
		for i := range 30 {
			due = append(due, store.RunChain{RunID: string(rune('a' + i%26)), Attempts: 1})
		}
		s := &fakeChainStore{due: due}
		starter := &fakeStarter{}
		require.NoError(t, NewChainRelay(s, starter, ChainRelayConfig{BatchSize: 10}).RunOnce(ctx))
		assert.Len(t, starter.started, 10)
		assert.Len(t, s.due, 20)
	})

	t.Run("RUNS-236 a relay that was not elected claims nothing and still reports the backlog", func(t *testing.T) {
		t.Parallel()
		s := &fakeChainStore{due: []store.RunChain{{RunID: "a", Attempts: 1}}}
		starter := &fakeStarter{}
		require.NoError(t, NewChainRelay(s, starter, ChainRelayConfig{Locker: unelectedLocker{}}).RunOnce(ctx))
		assert.Zero(t, s.claims)
		assert.Empty(t, starter.started)
		assert.Equal(t, 1, s.statRead, "a node that lost the election would otherwise keep reporting its last backlog")
	})

	t.Run("RUNS-236 a claim that failed is the pass's error", func(t *testing.T) {
		t.Parallel()
		s := &fakeChainStore{claimErr: errors.New("database is down")}
		require.Error(t, NewChainRelay(s, &fakeStarter{}, ChainRelayConfig{}).RunOnce(ctx))
	})
}
