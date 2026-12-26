package rest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// stateSource is the committed state the cache reads, with the clock it ages by.
type stateSource struct {
	state  store.ProjectState
	err    error
	reads  int
	during func()
	clock  time.Time
}

func newStateSource() (*stateSource, *projectStateCache) {
	source := &stateSource{clock: time.Unix(1_000, 0)}
	cache := newProjectStateCache(func(context.Context, store.ProjectScope) (store.ProjectState, error) {
		source.reads++
		state, err := source.state, source.err
		if source.during != nil {
			source.during()
		}
		return state, err
	})
	cache.now = func() time.Time { return source.clock }
	return source, cache
}

func TestProjectStateCache(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope, err := store.NewProjectScope("11111111-1111-7111-8111-111111111111")
	require.NoError(t, err)

	suspended := func(t *testing.T, cache *projectStateCache) bool {
		t.Helper()
		state, err := cache.get(ctx, scope)
		require.NoError(t, err)
		return state.Suspended
	}

	t.Run("PROJ-014 a warm answer is served without a read until it is too old", func(t *testing.T) {
		t.Parallel()
		source, cache := newStateSource()
		require.False(t, suspended(t, cache))
		source.state.Suspended = true

		source.clock = source.clock.Add(projectStateMaxAge - time.Nanosecond)
		assert.False(t, suspended(t, cache))
		assert.Equal(t, 1, source.reads)

		source.clock = source.clock.Add(time.Nanosecond)
		assert.True(t, suspended(t, cache), "a node that was told nothing refuses at the bound")
		assert.Equal(t, 2, source.reads)
	})

	t.Run("PROJ-014 an invalidation is acted on at once", func(t *testing.T) {
		t.Parallel()
		source, cache := newStateSource()
		require.False(t, suspended(t, cache))
		source.state.Suspended = true

		cache.invalidate(scope.ProjectID())

		assert.True(t, suspended(t, cache))
	})

	t.Run("PROJ-014 a read overtaken by an invalidation is not cached", func(t *testing.T) {
		t.Parallel()
		source, cache := newStateSource()
		source.during = func() {
			source.during = nil
			source.state.Suspended = true
			cache.invalidate(scope.ProjectID())
		}

		require.False(t, suspended(t, cache), "the request that read first keeps its answer")
		assert.True(t, suspended(t, cache))
		assert.Equal(t, 2, source.reads)
	})

	t.Run("PROJ-014 an answer ages from when its read began", func(t *testing.T) {
		t.Parallel()
		source, cache := newStateSource()
		source.during = func() {
			source.during = nil
			source.clock = source.clock.Add(projectStateMaxAge)
		}
		require.False(t, suspended(t, cache))
		source.state.Suspended = true

		assert.True(t, suspended(t, cache), "a slow read must not extend the bound")
	})

	t.Run("PROJ-014 a failed read is not cached", func(t *testing.T) {
		t.Parallel()
		source, cache := newStateSource()
		source.err = errors.New("database unavailable")
		_, err := cache.get(ctx, scope)
		require.ErrorIs(t, err, source.err)

		source.err = nil
		source.state.Suspended = true
		assert.True(t, suspended(t, cache))
	})

	t.Run("PROJ-014 the cache holds a bounded number of projects", func(t *testing.T) {
		t.Parallel()
		_, cache := newStateSource()
		for i := range maxCachedProjectStates + 100 {
			one, err := store.NewProjectScope(fmt.Sprintf("project-%d", i))
			require.NoError(t, err)
			_, err = cache.get(ctx, one)
			require.NoError(t, err)
		}
		assert.Len(t, cache.entries, maxCachedProjectStates)
	})
}

func TestProjectStateCacheConcurrentUse(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope("11111111-1111-7111-8111-111111111111")
	require.NoError(t, err)
	cache := newProjectStateCache(func(context.Context, store.ProjectScope) (store.ProjectState, error) {
		return store.ProjectState{}, nil
	})

	wg := tasks.New(t)
	for range 8 {
		wg.Go(func() {
			for range 200 {
				if _, err := cache.get(context.Background(), scope); err != nil {
					t.Error(err)
				}
				cache.invalidate(scope.ProjectID())
			}
		})
	}
	wg.Wait()
}
