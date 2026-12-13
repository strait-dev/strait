package api

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// slowProjectStates is a committed state whose read takes a while.
type slowProjectStates struct {
	suspended atomic.Bool
	reads     atomic.Int64
	takes     time.Duration
}

func (s *slowProjectStates) load(ctx context.Context, _ store.ProjectScope) (store.ProjectState, error) {
	s.reads.Add(1)
	state := store.ProjectState{Suspended: s.suspended.Load()}
	select {
	case <-time.After(s.takes):
		return state, nil
	case <-ctx.Done():
		return store.ProjectState{}, ctx.Err()
	}
}

func TestProjectStateMissesShareOneRead_PROJ078(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope("11111111-1111-7111-8111-111111111111")
	require.NoError(t, err)

	t.Run("requests that miss together read once", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			source := &slowProjectStates{takes: 10 * time.Millisecond}
			cache := newProjectStateCache(source.load)
			var wg conc.WaitGroup
			for range 64 {
				wg.Go(func() {
					_, err := cache.get(t.Context(), scope)
					assert.NoError(t, err)
				})
			}
			wg.Wait()
			assert.EqualValues(t, 1, source.reads.Load())
		})
	})

	t.Run("a request after an invalidation does not join the read before it", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			source := &slowProjectStates{takes: 10 * time.Millisecond}
			cache := newProjectStateCache(source.load)
			var wg conc.WaitGroup
			wg.Go(func() { _, _ = cache.get(t.Context(), scope) })
			synctest.Wait()

			source.suspended.Store(true)
			cache.invalidate(scope.ProjectID())
			state, err := cache.get(t.Context(), scope)
			wg.Wait()

			require.NoError(t, err)
			assert.True(t, state.Suspended)
		})
	})

	t.Run("a joined answer older than the bound is read again", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			source := &slowProjectStates{takes: projectStateMaxAge}
			cache := newProjectStateCache(source.load)
			var wg conc.WaitGroup
			wg.Go(func() { _, _ = cache.get(t.Context(), scope) })
			time.Sleep(time.Millisecond)

			source.suspended.Store(true)
			state, err := cache.get(t.Context(), scope)
			wg.Wait()

			require.NoError(t, err)
			assert.True(t, state.Suspended, "this node was told nothing, so only the bound protects it")
		})
	})

	t.Run("a request that gives up does not fail the others", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			source := &slowProjectStates{takes: 10 * time.Millisecond}
			cache := newProjectStateCache(source.load)
			leaving, leave := context.WithCancel(t.Context())
			var wg conc.WaitGroup
			wg.Go(func() { _, _ = cache.get(leaving, scope) })
			synctest.Wait()
			var joined error
			wg.Go(func() { _, joined = cache.get(t.Context(), scope) })
			synctest.Wait()

			leave()
			wg.Wait()

			require.NoError(t, joined)
		})
	})
}
