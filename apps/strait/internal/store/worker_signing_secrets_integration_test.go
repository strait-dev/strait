//go:build integration

package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// signingScopes are the scope of a whole project and that of one of its environments.
func signingScopes(t *testing.T, q *store.Queries) (project store.ProjectScope, environment store.TenantScope, environmentID string) {
	t.Helper()
	project = scopedProject(newID())
	env := &domain.Environment{ProjectID: project.ProjectID(), Name: "Staging", Slug: "staging"}
	require.NoError(t, q.CreateEnvironment(context.Background(), project, env))
	environment, err := store.NewScope(project.ProjectID(), env.ID)
	require.NoError(t, err)
	return project, environment, env.ID
}

func signingStore() *store.Queries {
	q := store.New(testDB.Pool)
	q.SetSecretEncryptionKey(webhookSecretKey)
	return q
}

func openedSigning(t *testing.T, q *store.Queries, scope store.TenantScope) (current, previous string) {
	t.Helper()
	secrets, err := q.OpenWorkerSigningSecrets(context.Background(), scope)
	require.NoError(t, err)
	return string(secrets.Current.Reveal()), string(secrets.Previous.Reveal())
}

// The first rotation makes the secret. A later one lets the secret before it sign too until the grace ends.
func TestWorkerSigningSecret_IsMadeRotatedAndDeleted(t *testing.T) {
	ctx := context.Background()
	q := signingStore()
	_, scope, _ := signingScopes(t, q)

	current, previous := openedSigning(t, q, scope)
	assert.Empty(t, current+previous)
	_, err := q.GetWorkerSigningSecretDates(ctx, scope)
	require.ErrorIs(t, err, store.ErrWorkerSigningSecretNotFound)
	require.ErrorIs(t, q.DeleteWorkerSigningSecret(ctx, scope), store.ErrWorkerSigningSecretNotFound)

	first, dates, err := q.RotateWorkerSigningSecret(ctx, scope, time.Hour)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(first.Reveal()), "whsec_"))
	assert.Nil(t, dates.RotatedAt)
	assert.Nil(t, dates.PreviousExpiresAt, "there was no secret before")
	var stored string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT secret FROM worker_signing_secrets WHERE project_id = $1`, scope.ProjectID()).Scan(&stored))
	assert.NotContains(t, stored, string(first.Reveal()))

	second, dates, err := q.RotateWorkerSigningSecret(ctx, scope, time.Hour)
	require.NoError(t, err)
	assert.NotNil(t, dates.RotatedAt)
	require.NotNil(t, dates.PreviousExpiresAt)
	assert.WithinDuration(t, time.Now().Add(time.Hour), *dates.PreviousExpiresAt, time.Minute)
	current, previous = openedSigning(t, q, scope)
	assert.Equal(t, string(second.Reveal()), current)
	assert.Equal(t, string(first.Reveal()), previous)
	read, err := q.GetWorkerSigningSecretDates(ctx, scope)
	require.NoError(t, err)
	assert.Equal(t, dates, read)

	_, err = testDB.Pool.Exec(ctx, `UPDATE worker_signing_secrets SET previous_expires_at = now() WHERE project_id = $1`, scope.ProjectID())
	require.NoError(t, err)
	_, previous = openedSigning(t, q, scope)
	assert.Empty(t, previous, "the grace ended")

	third, _, err := q.RotateWorkerSigningSecret(ctx, scope, 0)
	require.NoError(t, err)
	current, previous = openedSigning(t, q, scope)
	assert.Equal(t, string(third.Reveal()), current)
	assert.Empty(t, previous, "a rotation with no grace")

	require.NoError(t, q.DeleteWorkerSigningSecret(ctx, scope))
	current, _ = openedSigning(t, q, scope)
	assert.Empty(t, current)
}

// The workers of an environment and those of no environment have secrets of their own, in either order of making them.
func TestWorkerSigningSecret_AScopeHasItsOwn(t *testing.T) {
	ctx := context.Background()
	q := signingStore()
	project, environment, environmentID := signingScopes(t, q)
	otherProject, otherEnvironment, otherID := signingScopes(t, q)

	whole, _, err := q.RotateWorkerSigningSecret(ctx, project, 0)
	require.NoError(t, err)
	current, _ := openedSigning(t, q, environment)
	assert.Empty(t, current, "an environment does not take that of the project")
	own, _, err := q.RotateWorkerSigningSecret(ctx, environment, 0)
	require.NoError(t, err)
	current, _ = openedSigning(t, q, project)
	assert.Equal(t, string(whole.Reveal()), current)
	current, _ = openedSigning(t, q, environment)
	assert.Equal(t, string(own.Reveal()), current)
	for _, scope := range []store.TenantScope{otherProject, otherEnvironment} {
		current, _ = openedSigning(t, q, scope)
		assert.Empty(t, current)
	}

	// An environment of another project, one that does not exist and a deleted project get none.
	foreign, err := store.NewScope(project.ProjectID(), otherID)
	require.NoError(t, err)
	unknown, err := store.NewScope(project.ProjectID(), newID())
	require.NoError(t, err)
	for _, scope := range []store.TenantScope{foreign, unknown} {
		_, _, err = q.RotateWorkerSigningSecret(ctx, scope, 0)
		require.ErrorIs(t, err, store.ErrProjectNotFound)
	}
	gone := scopedProject(newID())
	_, err = testDB.Pool.Exec(ctx, `INSERT INTO projects (id, org_id, name, deleted_at) VALUES ($1, org_id_of('secrets-org'), 'p', now())`, gone.ProjectID())
	require.NoError(t, err)
	_, _, err = q.RotateWorkerSigningSecret(ctx, gone, 0)
	require.ErrorIs(t, err, store.ErrProjectNotFound, "a deleted project")

	// Its secret goes with the environment, and that of the project stays.
	require.NoError(t, q.DeleteWorkerSigningSecret(ctx, project))
	current, _ = openedSigning(t, q, environment)
	assert.Equal(t, string(own.Reveal()), current)
	_, err = testDB.Pool.Exec(ctx, `DELETE FROM environments WHERE id = $1`, environmentID)
	require.NoError(t, err)
	current, _ = openedSigning(t, q, environment)
	assert.Empty(t, current)
}

// A secret that cannot be opened is an error and never reads as none, which would send a call unsigned.
func TestWorkerSigningSecret_OneThatDoesNotOpenIsAnError(t *testing.T) {
	ctx := context.Background()
	q := signingStore()
	project, environment, environmentID := signingScopes(t, q)
	secret, _, err := q.RotateWorkerSigningSecret(ctx, project, 0)
	require.NoError(t, err)

	for name, key := range map[string]string{"another key": strings.Repeat("f", 32), "no key": ""} {
		wrong := store.New(testDB.Pool)
		wrong.SetSecretEncryptionKey(key)
		_, err := wrong.OpenWorkerSigningSecrets(ctx, project)
		require.Error(t, err, name)
	}
	_, _, err = store.New(testDB.Pool).RotateWorkerSigningSecret(ctx, project, 0)
	require.Error(t, err, "nothing is stored in plain text")

	rotated := store.New(testDB.Pool)
	rotated.SetSecretEncryptionKey(strings.Repeat("f", 32))
	rotated.SetOldSecretEncryptionKeys([]string{webhookSecretKey})
	current, _ := openedSigning(t, rotated, project)
	assert.Equal(t, string(secret.Reveal()), current, "a key of before still opens it")

	_, err = testDB.Pool.Exec(ctx, `INSERT INTO worker_signing_secrets (project_id, environment_id, secret)
		SELECT project_id, $2, secret FROM worker_signing_secrets WHERE project_id = $1`, project.ProjectID(), environmentID)
	require.NoError(t, err)
	_, err = q.OpenWorkerSigningSecrets(ctx, environment)
	require.Error(t, err, "a secret copied from another scope of the project")
}

// Two first calls make one secret, and the later of them keeps the other's for its grace.
func TestWorkerSigningSecret_TwoFirstRotationsLoseNone(t *testing.T) {
	ctx := context.Background()
	q := signingStore()
	project, _, _ := signingScopes(t, q)
	made := make(chan string, 2)
	group := tasks.New(t)
	for range 2 {
		group.Go(func() {
			secret, _, err := q.RotateWorkerSigningSecret(ctx, project, time.Hour)
			assert.NoError(t, err)
			made <- string(secret.Reveal())
		})
	}
	group.Wait()
	current, previous := openedSigning(t, q, project)
	assert.ElementsMatch(t, []string{<-made, <-made}, []string{current, previous})
}

func isolationWorkerSigningSecret(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	q.SetSecretEncryptionKey(webhookSecretKey)
	_, _, err := q.RotateWorkerSigningSecret(ctx, owner, 0)
	require.NoError(t, err)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetWorkerSigningSecretDates(ctx, scope)
			if errors.Is(err, store.ErrWorkerSigningSecretNotFound) {
				return false, nil
			}
			return err == nil, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, _, err := q.RotateWorkerSigningSecret(ctx, scope, 0)
			return err
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}
