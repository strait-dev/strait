//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A caller bound to one environment reads the jobs of that environment, their
// versions and their batch operations, and nothing of another environment or
// project. The filter is in the statement, so a page is never short because
// newer rows belong elsewhere.
func TestScopedJobReadsHoldAnEnvironment(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	project := scopedProject(newID())
	staging := mustEnvironmentScope(t, ctx, q, project, "staging")
	production := mustEnvironmentScope(t, ctx, q, project, "production")

	// The staging job is the oldest, so a page of one finds it only when the
	// statement itself narrows to staging.
	mine := mustTaggedJob(t, ctx, q, project.ProjectID(), staging.EnvironmentID())
	theirs := mustTaggedJob(t, ctx, q, project.ProjectID(), production.EnvironmentID())
	foreign := mustTaggedJob(t, ctx, q, newID(), "")

	jobIDs := func(jobs []domain.Job) []string {
		return lo.Map(jobs, func(j domain.Job, _ int) string { return j.ID })
	}

	t.Run("DB-004 a job list holds the scope's environment only", func(t *testing.T) {
		listed, err := q.ListJobs(ctx, staging, 1, nil)
		require.NoError(t, err)
		assert.Equal(t, []string{mine.ID}, jobIDs(listed))

		all, err := q.ListJobs(ctx, project, 10, nil)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{mine.ID, theirs.ID}, jobIDs(all))
		assert.NotContains(t, jobIDs(all), foreign.ID)
	})

	t.Run("DB-004 a job list by tag holds the scope's environment only", func(t *testing.T) {
		for _, value := range []string{"", "core"} {
			listed, err := q.ListJobsByTag(ctx, staging, "team", value, 1, nil)
			require.NoError(t, err)
			assert.Equal(t, []string{mine.ID}, jobIDs(listed), "tag value %q", value)

			all, err := q.ListJobsByTag(ctx, project, "team", value, 10, nil)
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{mine.ID, theirs.ID}, jobIDs(all), "tag value %q", value)
		}
	})

	t.Run("DB-003 a slug in another environment is not found", func(t *testing.T) {
		_, err := q.GetJobBySlug(ctx, staging, theirs.Slug)
		require.ErrorIs(t, err, store.ErrJobNotFound)
		got, err := q.GetJobBySlug(ctx, staging, mine.Slug)
		require.NoError(t, err)
		assert.Equal(t, mine.ID, got.ID)
	})

	t.Run("DB-003 versions of a job in another environment are not listed or read", func(t *testing.T) {
		theirs.Name = "renamed"
		require.NoError(t, q.UpdateJob(ctx, scopedProject(theirs.ProjectID), theirs))
		versions, err := q.ListJobVersionsByJob(ctx, project, theirs.ID, 10, nil)
		require.NoError(t, err)
		require.NotEmpty(t, versions)

		hidden, err := q.ListJobVersionsByJob(ctx, staging, theirs.ID, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, hidden)
		_, err = q.GetJobVersionByVersionID(ctx, staging, theirs.ID, versions[0].VersionID)
		require.ErrorIs(t, err, store.ErrJobVersionNotFound)
		// The version id of one job does not resolve under another.
		_, err = q.GetJobVersionByVersionID(ctx, project, mine.ID, versions[0].VersionID)
		require.ErrorIs(t, err, store.ErrJobVersionNotFound)
	})

	t.Run("DB-003 batch operations of another environment are not listed or read", func(t *testing.T) {
		ops := map[string]*domain.BatchOperation{}
		for _, job := range []*domain.Job{mine, theirs} {
			op := &domain.BatchOperation{ID: newID(), ProjectID: project.ProjectID(), JobID: job.ID, ItemCount: 1}
			require.NoError(t, q.CreateBatchOperation(ctx, op))
			ops[job.ID] = op
		}

		listed, err := q.ListBatchOperations(ctx, staging, 1, nil)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, ops[mine.ID].ID, listed[0].ID)

		_, err = q.GetBatchOperation(ctx, staging, ops[theirs.ID].ID)
		require.ErrorIs(t, err, store.ErrBatchOperationNotFound)

		all, err := q.ListBatchOperations(ctx, project, 10, nil)
		require.NoError(t, err)
		assert.True(t, slices.ContainsFunc(all, func(o domain.BatchOperation) bool { return o.ID == ops[theirs.ID].ID }))
	})
}

func mustEnvironmentScope(t *testing.T, ctx context.Context, q *store.Queries, project store.ProjectScope, name string) store.Scope {
	t.Helper()
	env := &domain.Environment{Name: name, Slug: name + "-" + newID()}
	require.NoError(t, q.CreateEnvironment(ctx, project, env))
	scope, err := store.NewScope(project.ProjectID(), env.ID)
	require.NoError(t, err)
	return scope
}

func mustTaggedJob(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) *domain.Job {
	t.Helper()
	job := baseJob(newID(), projectID)
	job.EnvironmentID = environmentID
	job.Tags = map[string]string{"team": "core"}
	require.NoError(t, q.CreateJob(ctx, job))
	return job
}
