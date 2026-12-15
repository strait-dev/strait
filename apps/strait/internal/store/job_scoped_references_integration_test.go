//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestJobReferencesStayInTheirProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectA, projectB := newID(), newID()
	envA := mustEnvironmentScope(t, ctx, q, scopedProject(projectA), "staging")
	envB := mustEnvironmentScope(t, ctx, q, scopedProject(projectB), "staging")

	newGroup := func(projectID string) *domain.JobGroup {
		group := &domain.JobGroup{ProjectID: projectID, Name: "group-" + projectID, Slug: "group-" + projectID}
		require.NoError(t, q.CreateJobGroup(ctx, scopedProject(projectID), group))
		return group
	}
	groupA, groupB := newGroup(projectA), newGroup(projectB)

	t.Run("DB-055 a job may name its own project's environment and group", func(t *testing.T) {
		job := baseJob(newID(), projectA)
		job.EnvironmentID = envA.EnvironmentID()
		job.GroupID = groupA.ID
		require.NoError(t, q.CreateJob(ctx, job))
	})

	t.Run("DB-055 a job cannot name another project's environment", func(t *testing.T) {
		job := baseJob(newID(), projectA)
		job.EnvironmentID = envB.EnvironmentID()
		require.ErrorIs(t, q.CreateJob(ctx, job), store.ErrEnvironmentNotFound)
	})

	t.Run("DB-055 a job cannot name another project's group", func(t *testing.T) {
		job := baseJob(newID(), projectA)
		job.GroupID = groupB.ID
		require.ErrorIs(t, q.CreateJob(ctx, job), store.ErrJobGroupNotFound)
	})

	t.Run("DB-055 an update cannot move a job onto another project's environment or group", func(t *testing.T) {
		job := baseJob(newID(), projectA)
		require.NoError(t, q.CreateJob(ctx, job))

		changed := *job
		changed.EnvironmentID = envB.EnvironmentID()
		require.ErrorIs(t, q.UpdateJob(ctx, scopedProject(projectA), &changed), store.ErrEnvironmentNotFound)

		changed = *job
		changed.GroupID = groupB.ID
		require.ErrorIs(t, q.UpdateJob(ctx, scopedProject(projectA), &changed), store.ErrJobGroupNotFound)
	})

	t.Run("DB-055 the other project's environment and group stay deletable", func(t *testing.T) {
		require.NoError(t, q.DeleteEnvironment(ctx, envB, envB.EnvironmentID()))
		require.NoError(t, q.DeleteJobGroup(ctx, scopedProject(projectB), groupB.ID))
	})
}
