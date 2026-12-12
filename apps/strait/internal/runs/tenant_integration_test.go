//go:build integration

package runs_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestTriggerTenantIsolation(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-025 the same key in two projects creates two runs that neither project can reach", func(t *testing.T) {
		env := newIntegrationEnv(t)
		jobA := env.job(t, "proj-runs-025-a")
		jobB := env.job(t, "proj-runs-025-b")

		a := env.trigger(t, jobA, "shared-key")
		b := env.trigger(t, jobB, "shared-key")

		assert.False(t, b.Existing)
		assert.NotEqual(t, a.Run.ID, b.Run.ID)
		assert.Equal(t, 2, env.count(t, `SELECT count(DISTINCT project_id) FROM trigger_keys WHERE key = 'shared-key'`))

		scopeB, err := store.NewProjectScope(jobB.ProjectID)
		require.NoError(t, err)
		held, err := env.store.TriggerKeyRunID(ctx, scopeB, store.TriggerKeyJob, jobA.ID, "shared-key")
		require.NoError(t, err)
		assert.Empty(t, held, "another project reads no key of this one")

		_, err = env.service.Get(ctx, scopeB, a.Run.ID)
		require.Error(t, err)
		_, err = env.service.Cancel(ctx, scopeB, []string{a.Run.ID}, "not mine")
		require.Error(t, err)
		listed, err := env.service.List(ctx, scopeB, 10, nil)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, b.Run.ID, listed[0].ID)
	})

	t.Run("RUNS-025 the same key in two environments of one project creates two runs", func(t *testing.T) {
		env := newIntegrationEnv(t)
		projectID := testutil.ID("proj-runs-025-env")
		job := func(slug string) *domain.Job {
			environment := &domain.Environment{ProjectID: projectID, Name: slug, Slug: slug}
			require.NoError(t, env.store.CreateEnvironment(ctx, testutil.AccessProjectScope(projectID), environment))
			job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
			job.EnvironmentID = environment.ID
			require.NoError(t, env.store.CreateJob(ctx, job))
			return job
		}
		staging, production := job("staging"), job("production")

		a := env.trigger(t, staging, "shared-key")
		b := env.trigger(t, production, "shared-key")

		assert.False(t, b.Existing)
		assert.NotEqual(t, a.Run.ID, b.Run.ID)
		assert.Equal(t, 2, env.count(t, `SELECT count(DISTINCT environment_id) FROM trigger_keys WHERE key = 'shared-key'`))
	})
}
