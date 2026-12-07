//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_PROJ010_DeleteProjectKeepsTombstoneAndStopsWork(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	p := &domain.Project{ID: newID(), OrgID: "org-proj-010", Name: "Tombstone"}
	require.NoError(t, st.CreateProject(ctx, p))
	job := mustCreateJob(t, ctx, st, p.ID)
	wf := &domain.Workflow{
		ID: newID(), ProjectID: p.ID, Name: "nightly", Slug: "nightly",
		Enabled: true, Version: 1, Cron: "*/5 * * * *",
	}
	require.NoError(t, st.CreateWorkflow(ctx, wf))
	require.NoError(t, st.CreateAPIKey(ctx, &domain.APIKey{
		ProjectID: p.ID, Name: "k", KeyHash: "hash-" + newID(), KeyPrefix: "strait_abcd", Scopes: []string{domain.ScopeAll},
	}))

	require.NoError(t, st.DeleteProject(ctx, scopedProject(p.ID)))

	var jobEnabled, wfEnabled bool
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT enabled FROM jobs WHERE id = $1`, job.ID).Scan(&jobEnabled))
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT enabled FROM workflows WHERE id = $1`, wf.ID).Scan(&wfEnabled))
	assert.False(t, jobEnabled, "the project's jobs and schedules stop")
	assert.False(t, wfEnabled, "the project's workflows stop")

	var tombstoned bool
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT deleted_at IS NOT NULL FROM projects WHERE id = $1`, p.ID).Scan(&tombstoned))
	assert.True(t, tombstoned, "the project row is kept with deleted_at set")

	var keys int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM api_keys WHERE project_id = $1`, p.ID).Scan(&keys))
	assert.Zero(t, keys, "the project's keys are removed")

	_, err := st.GetProject(ctx, scopedProject(p.ID))
	assert.ErrorIs(t, err, store.ErrProjectNotFound)
}

func TestIntegration_PROJ024_EnvironmentSlugIsUniquePerProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectID := testutil.ID("proj-024-" + newID())
	first := &domain.Environment{ProjectID: projectID, Name: "Staging", Slug: "staging"}
	require.NoError(t, q.CreateEnvironment(ctx, scopedProject(first.ProjectID), first))

	dup := &domain.Environment{ProjectID: projectID, Name: "Staging again", Slug: "staging"}
	err := q.CreateEnvironment(ctx, scopedProject(dup.ProjectID), dup)
	require.Error(t, err)
	assert.True(t, errors.Is(err, store.ErrEnvironmentSlugTaken), "got %v", err)

	other := &domain.Environment{ProjectID: testutil.ID("proj-024-other-" + newID()), Name: "Staging", Slug: "staging"}
	assert.NoError(t, q.CreateEnvironment(ctx, scopedProject(other.ProjectID), other), "the same slug in another project is allowed")

	second := &domain.Environment{ProjectID: projectID, Name: "Production", Slug: "production"}
	require.NoError(t, q.CreateEnvironment(ctx, scopedProject(second.ProjectID), second))
	second.Slug = "staging"
	err = q.UpdateEnvironment(ctx, scopedProject(second.ProjectID), second)
	assert.True(t, errors.Is(err, store.ErrEnvironmentSlugTaken), "renaming onto a taken slug: %v", err)
}

func TestIntegration_PROJ047_DuplicateSecretNameInOneScope(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-047-" + newID())
	env := &domain.Environment{ProjectID: projectID, Name: "Production", Slug: "production"}
	require.NoError(t, q.CreateEnvironment(ctx, scopedProject(env.ProjectID), env))
	jobA := mustCreateJob(t, ctx, q, projectID)
	jobB := mustCreateJob(t, ctx, q, projectID)

	mk := func(jobID, value string) *domain.JobSecret {
		return &domain.JobSecret{ProjectID: projectID, JobID: jobID, Environment: env.ID, SecretKey: "API_TOKEN", Value: domain.NewSecretValue([]byte(value))}
	}

	require.NoError(t, q.CreateJobSecret(ctx, scopedProject(projectID), mk(jobA.ID, "v1")))
	err := q.CreateJobSecret(ctx, scopedProject(projectID), mk(jobA.ID, "v2"))
	assert.True(t, errors.Is(err, store.ErrJobSecretExists), "same job scope: %v", err)
	assert.NoError(t, q.CreateJobSecret(ctx, scopedProject(projectID), mk(jobB.ID, "v3")), "the same name in another job scope is a different secret")

	require.NoError(t, q.CreateJobSecret(ctx, scopedProject(projectID), mk("", "env-wide")))
	err = q.CreateJobSecret(ctx, scopedProject(projectID), mk("", "env-wide-2"))
	assert.True(t, errors.Is(err, store.ErrJobSecretExists), "same environment scope: %v", err)

	got, err := q.ListJobSecretsByJob(ctx, scopedProject(projectID), jobA.ID, env.ID)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "v1", string(got[0].Value.Reveal()), "the first value is kept")
}
