package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/usage"
)

func TestNewUsageRuntime(t *testing.T) {
	t.Parallel()

	t.Run("limits and mode come from config", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{
			UsageLimits:      `{"default":{"jobs":3},"projects":{"prj_01ma47ahe7fhfrztc0j3r8me8g":{"runs_per_month":10}}}`,
			UsageEnforcement: "warn",
		}
		rt, err := newUsageRuntime(cfg, nil, nil)
		require.NoError(t, err)

		assert.Equal(t, usage.ModeWarn, rt.svc.Mode())
		limit, ok := rt.svc.Limit("anyone", usage.LimitJobs)
		require.True(t, ok)
		assert.Equal(t, int64(3), limit)
		project, err := domain.ParseID(domain.IDPrefixProject, "prj_01ma47ahe7fhfrztc0j3r8me8g")
		require.NoError(t, err)
		assert.Equal(t, []string{project.String()}, rt.projects)
	})

	t.Run("no limits configured means nothing is limited", func(t *testing.T) {
		t.Parallel()
		rt, err := newUsageRuntime(&config.Config{UsageEnforcement: "enforce"}, nil, nil)
		require.NoError(t, err)

		_, ok := rt.svc.Limit("p1", usage.LimitJobs)
		assert.False(t, ok)
		assert.Empty(t, rt.projects)
	})

	t.Run("an invalid limit stops start", func(t *testing.T) {
		t.Parallel()
		_, err := newUsageRuntime(&config.Config{UsageLimits: `{"default":{"jobs":0}}`, UsageEnforcement: "enforce"}, nil, nil)
		require.Error(t, err)
		var cfgErr *usage.ConfigError
		assert.ErrorAs(t, err, &cfgErr)
	})
}

func TestUsageSeams_NilWhenNotWired(t *testing.T) {
	t.Parallel()

	assert.Nil(t, usageProjectLimit(nil))
	assert.Nil(t, usagePriorityLimit(nil))

	rt, err := newUsageRuntime(&config.Config{UsageLimits: `{"default":{"max_dispatch_priority":2}}`, UsageEnforcement: "enforce"}, nil, nil)
	require.NoError(t, err)
	seam := usagePriorityLimit(rt)
	require.NotNil(t, seam)
	require.NoError(t, seam.CheckDispatchPriority(context.Background(), "p1", 2))
	require.ErrorIs(t, seam.CheckDispatchPriority(context.Background(), "p1", 3), usage.ErrOverLimit)
}
