package workflows

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

type limitsReader struct {
	limits RunLimits
	err    error
	reads  int
}

func (r *limitsReader) WorkflowRunLimits(context.Context, store.ProjectScope) (RunLimits, error) {
	r.reads++
	return r.limits, r.err
}

func TestLimitsCache(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope(uuid.NewString())
	require.NoError(t, err)
	now := time.Now()
	cacheOf := func(r *limitsReader) *LimitsCache {
		c := NewLimitsCache(r)
		c.now = func() time.Time { return now }
		return c
	}

	t.Run("a project without settings has the defaults, and none is above the maximum", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct{ set, want RunLimits }{
			{want: RunLimits{Steps: 1000, Branches: 200}},
			{set: RunLimits{Steps: 10_000, Branches: 1000}, want: RunLimits{Steps: 10_000, Branches: 1000}},
			{set: RunLimits{Steps: 10_001, Branches: 1001}, want: RunLimits{Steps: 10_000, Branches: 1000}},
			{set: RunLimits{Steps: 5}, want: RunLimits{Steps: 5, Branches: 200}},
		} {
			got, err := cacheOf(&limitsReader{limits: tc.set}).of(t.Context(), scope)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		}
		var none *LimitsCache
		got, err := none.of(t.Context(), scope)
		require.NoError(t, err)
		assert.Equal(t, DefaultRunLimits(), got)
	})

	t.Run("a setting is read again when it is old, and kept while it cannot be read", func(t *testing.T) {
		t.Parallel()
		at := now
		r := &limitsReader{limits: RunLimits{Steps: 5000, Branches: 500}}
		c := NewLimitsCache(r)
		c.now = func() time.Time { return at }
		for range 3 {
			_, err := c.of(t.Context(), scope)
			require.NoError(t, err)
		}
		assert.Equal(t, 1, r.reads)

		at = at.Add(runLimitsFresh)
		r.err = errors.New("the database is away")
		got, err := c.of(t.Context(), scope)
		require.NoError(t, err)
		assert.Equal(t, RunLimits{Steps: 5000, Branches: 500}, got)
		assert.Equal(t, 2, r.reads)
	})

	t.Run("a project never read gives the error, not a lower limit", func(t *testing.T) {
		t.Parallel()
		_, err := cacheOf(&limitsReader{err: errors.New("the database is away")}).of(t.Context(), scope)
		require.Error(t, err)
	})
}

func TestBranchesOfSave(t *testing.T) {
	t.Parallel()
	groups, paths, selects := branchesOfSave(&SaveRequest{Steps: []StepWrite{
		{Name: "top"},
		{Name: "a", Branch: "pages:0:one"},
		{Name: "b", Branch: "pages:0:one"},
		{Name: "c", Branch: "pages:0:two/parts:1:x"},
	}})
	assert.Equal(t, []string{"pages:0:", "pages:0:two/parts:1:"}, groups)
	assert.Equal(t, []string{"pages:0:one", "pages:0:two", "pages:0:two/parts:1:x"}, paths)
	assert.False(t, selects)
}

func TestCheckSelects_TheLimitIsTheOneOfTheProject(t *testing.T) {
	t.Parallel()
	require.NoError(t, checkSelects(selectSave(branchesOf(DefaultMaxBranches)), DefaultMaxBranches))
	var refused *ProtocolError
	require.ErrorAs(t, checkSelects(selectSave(branchesOf(DefaultMaxBranches+1)), DefaultMaxBranches), &refused)
	assert.Contains(t, refused.Message, "1 to 200 branches")
}
