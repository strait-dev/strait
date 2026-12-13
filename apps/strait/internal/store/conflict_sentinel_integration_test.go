//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A create whose message names the conflict reports its sentinel error, mapped
// from the unique index the server names. The store keeps no other conflict
// handling: a violation raised by any other key reaches the API as the error it
// is, and the API answers it with a 409 (see the conflict tests of the API).
// Each case writes the same key twice and checks that the second write fails
// with the sentinel and leaves one row.

func TestEventKeyConflictIsReportedAsSentinel(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-evt-key-" + newID())
	job := mustCreateJob(t, ctx, q, projectID)
	run := mustCreateRun(t, ctx, q, job)
	newTrigger := func(key string) *domain.EventTrigger {
		now := time.Now()
		return &domain.EventTrigger{
			ID:          newID(),
			EventKey:    key,
			ProjectID:   projectID,
			SourceType:  "job_run",
			JobRunID:    run.ID,
			Status:      "waiting",
			TimeoutSecs: 60,
			RequestedAt: now,
			ExpiresAt:   now.Add(time.Minute),
		}
	}
	require.NoError(t, q.CreateEventTrigger(ctx, newTrigger("order.created")))

	t.Run("REST-200 a taken event key is reported as ErrEventKeyConflict", func(t *testing.T) {
		require.ErrorIs(t, q.CreateEventTrigger(ctx, newTrigger("order.created")), store.ErrEventKeyConflict)

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM event_triggers WHERE project_id = $1`, projectID).Scan(&n))
		assert.Equal(t, 1, n, "the refused trigger was not saved")
	})
}

func TestProjectSlugConflictIsReportedAsSentinel(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	const org = "org-project-slug"
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: testutil.ID("proj-slug-a-" + newID()), OrgID: org, Name: "a", Slug: "same"}))

	t.Run("REST-201 a taken project slug is reported as ErrProjectSlugTaken", func(t *testing.T) {
		otherID := testutil.ID("proj-slug-b-" + newID())
		err := q.CreateProject(ctx, &domain.Project{ID: otherID, OrgID: org, Name: "b", Slug: "same"})
		require.ErrorIs(t, err, store.ErrProjectSlugTaken)

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM projects WHERE id = $1`, otherID).Scan(&n))
		assert.Zero(t, n, "the refused project was not saved")
	})
}

func TestEnvironmentDeleteConflictIsReportedAsSentinel(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-delete-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "env delete"}))
	parent := &domain.Environment{ProjectID: projectID, Name: "parent", Slug: "parent"}
	projectScope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	require.NoError(t, q.CreateEnvironment(ctx, projectScope, parent))
	child := &domain.Environment{ProjectID: projectID, Name: "child", Slug: "child", ParentID: parent.ID}
	require.NoError(t, q.CreateEnvironment(ctx, projectScope, child))

	t.Run("REST-202 deleting an environment others inherit from is reported as ErrEnvironmentHasChildren", func(t *testing.T) {
		require.ErrorIs(t, q.DeleteEnvironment(ctx, projectScope, parent.ID), store.ErrEnvironmentHasChildren)

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM environments WHERE id = $1`, parent.ID).Scan(&n))
		assert.Equal(t, 1, n, "the environment is still there")
	})
}

func TestCreateConflictsAreReportedAsSentinels(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-create-conflicts-" + newID())
	projectScope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "create conflicts"}))

	t.Run("REST-203 a taken job slug is reported as ErrJobSlugConflict", func(t *testing.T) {
		first := baseJob(newID(), projectID)
		first.Slug = "taken"
		require.NoError(t, q.CreateJob(ctx, first))

		dup := baseJob(newID(), projectID)
		dup.Slug = "taken"
		require.ErrorIs(t, q.CreateJob(ctx, dup), store.ErrJobSlugConflict)

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE project_id = $1 AND slug = $2`, projectID, "taken").Scan(&n))
		assert.Equal(t, 1, n)
	})

	t.Run("REST-204 a taken environment slug is reported as ErrEnvironmentSlugTaken on create and rename", func(t *testing.T) {
		taken := &domain.Environment{ProjectID: projectID, Name: "taken", Slug: "taken"}
		require.NoError(t, q.CreateEnvironment(ctx, projectScope, taken))
		renamed := &domain.Environment{ProjectID: projectID, Name: "renamed", Slug: "renamed"}
		require.NoError(t, q.CreateEnvironment(ctx, projectScope, renamed))

		err := q.CreateEnvironment(ctx, projectScope, &domain.Environment{ProjectID: projectID, Name: "dup", Slug: "taken"})
		require.ErrorIs(t, err, store.ErrEnvironmentSlugTaken)

		renamed.Slug = "taken"
		require.ErrorIs(t, q.UpdateEnvironment(ctx, projectScope, renamed), store.ErrEnvironmentSlugTaken)
	})

	t.Run("REST-205 a taken secret key is reported as ErrJobSecretExists", func(t *testing.T) {
		env := &domain.Environment{ProjectID: projectID, Name: "secrets", Slug: "secrets"}
		require.NoError(t, q.CreateEnvironment(ctx, projectScope, env))
		newSecret := func(key string) *domain.JobSecret {
			return &domain.JobSecret{ProjectID: projectID, Environment: env.ID, SecretKey: key, Value: domain.NewSecretValue([]byte("v"))}
		}
		q.SetSealer(testSealer(t))
		require.NoError(t, q.CreateJobSecret(ctx, projectScope, newSecret("TAKEN")))

		require.ErrorIs(t, q.CreateJobSecret(ctx, projectScope, newSecret("TAKEN")), store.ErrJobSecretExists)

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM secrets WHERE project_id = $1 AND name = 'TAKEN'`, projectID).Scan(&n))
		assert.Equal(t, 1, n)
	})
}
