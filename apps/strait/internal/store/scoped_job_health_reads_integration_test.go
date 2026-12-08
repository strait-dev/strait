//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A request reads a job's health and its dependencies through the project of the caller. A job of
// another project has an empty total and no dependencies, and a missing scope reads nothing.
func TestScopedJobHealthAndDependencyReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	system := store.NewSystemScope("scoped-job-health-test")

	projectID := newID()
	owner := scopedProject(projectID)
	other := scopedProject(newID())
	job := mustCreateJob(t, ctx, q, projectID)
	upstream := mustCreateJob(t, ctx, q, projectID)
	now := time.Now()
	duration := 10 * time.Second
	require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{
		{ProjectID: job.ProjectID, JobID: job.ID, CreatedAt: now, State: domain.RunStateCompleted, Duration: &duration},
	}))
	require.NoError(t, q.CreateJobDependency(ctx, &domain.JobDependency{JobID: job.ID, DependsOnJobID: upstream.ID}))

	t.Run("DB-001 the owner reads the health of its job", func(t *testing.T) {
		stats, err := q.GetJobHealthStatsScoped(ctx, owner, job.ID, now.Add(-time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 1, stats.TotalRuns)
	})
	t.Run("DB-002 another project reads an empty total", func(t *testing.T) {
		stats, err := q.GetJobHealthStatsScoped(ctx, other, job.ID, now.Add(-time.Hour))
		require.NoError(t, err)
		assert.Zero(t, stats.TotalRuns)
	})
	t.Run("DB-004 the owner lists the dependencies and another project none", func(t *testing.T) {
		deps, err := q.ListJobDependenciesScoped(ctx, owner, job.ID, 10, nil)
		require.NoError(t, err)
		require.Len(t, deps, 1)
		assert.Equal(t, upstream.ID, deps[0].DependsOnJobID)

		foreign, err := q.ListJobDependenciesScoped(ctx, other, job.ID, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, foreign)
	})
	t.Run("DB-002 another project does not read the dependency list version", func(t *testing.T) {
		version, err := q.GetJobDependencyListVersionScoped(ctx, owner, job.ID)
		require.NoError(t, err)
		assert.Positive(t, version)

		_, foreign := q.GetJobDependencyListVersionScoped(ctx, other, job.ID)
		_, unknown := q.GetJobDependencyListVersionScoped(ctx, other, testutil.ID("job-unknown"))
		require.ErrorIs(t, foreign, store.ErrJobNotFound)
		require.ErrorIs(t, unknown, store.ErrJobNotFound)
		assert.Equal(t, unknown.Error(), foreign.Error())
	})
	t.Run("DB-013 no scope is refused", func(t *testing.T) {
		_, err := q.GetJobHealthStatsScoped(ctx, store.ProjectScope{}, job.ID, now.Add(-time.Hour))
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.ListJobDependenciesScoped(ctx, store.ProjectScope{}, job.ID, 10, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.GetJobDependencyListVersionScoped(ctx, store.ProjectScope{}, job.ID)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}
