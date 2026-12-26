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

	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const webhookSecretKey = "0123456789abcdef0123456789abcdef"

// secretProject is a project and a store that can encrypt its webhook secret.
func secretProject(t *testing.T) (*store.Queries, store.ProjectScope) {
	t.Helper()
	q := store.New(testDB.Pool)
	q.SetSecretEncryptionKey(webhookSecretKey)
	return q, scopedProject(newID())
}

// The first rotation makes the secret of a project. A later one lets the secret before it sign too until the grace ends.
func TestEVT136_TheWebhookSecretOfAProjectIsMadeAndRotated(t *testing.T) {
	ctx := context.Background()
	q, scope := secretProject(t)
	_, other := secretProject(t)

	current, previous, until, err := q.OpenProjectWebhookSecrets(ctx, scope)
	require.NoError(t, err)
	assert.Empty(t, current+previous)
	assert.Nil(t, until)
	_, err = q.GetProjectWebhookSecretDates(ctx, scope)
	require.ErrorIs(t, err, store.ErrProjectWebhookSecretNotFound)

	first, dates, err := q.RotateProjectWebhookSecret(ctx, scope, time.Hour)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(first.Reveal()), "whsec_"))
	assert.Nil(t, dates.RotatedAt)
	assert.Nil(t, dates.PreviousExpiresAt, "there was no secret before")
	var stored string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT secret FROM project_webhook_secrets WHERE project_id = $1`, scope.ProjectID()).Scan(&stored))
	assert.NotContains(t, stored, string(first.Reveal()))

	second, dates, err := q.RotateProjectWebhookSecret(ctx, scope, time.Hour)
	require.NoError(t, err)
	assert.NotNil(t, dates.RotatedAt)
	current, previous, until, err = q.OpenProjectWebhookSecrets(ctx, scope)
	require.NoError(t, err)
	assert.Equal(t, string(second.Reveal()), current)
	assert.Equal(t, string(first.Reveal()), previous)
	require.NotNil(t, until)
	assert.WithinDuration(t, time.Now().Add(time.Hour), *until, time.Minute)
	read, err := q.GetProjectWebhookSecretDates(ctx, scope)
	require.NoError(t, err)
	assert.Equal(t, dates, read)

	_, err = testDB.Pool.Exec(ctx, `UPDATE project_webhook_secrets SET previous_expires_at = now() WHERE project_id = $1`, scope.ProjectID())
	require.NoError(t, err)
	_, previous, until, err = q.OpenProjectWebhookSecrets(ctx, scope)
	require.NoError(t, err)
	assert.Empty(t, previous, "the grace ended")
	assert.Nil(t, until)

	third, _, err := q.RotateProjectWebhookSecret(ctx, scope, 0)
	require.NoError(t, err)
	current, previous, _, err = q.OpenProjectWebhookSecrets(ctx, scope)
	require.NoError(t, err)
	assert.Equal(t, string(third.Reveal()), current)
	assert.Empty(t, previous, "a rotation with no grace")

	current, _, _, err = q.OpenProjectWebhookSecrets(ctx, other)
	require.NoError(t, err)
	assert.Empty(t, current, "another project")
	_, err = testDB.Pool.Exec(ctx, `INSERT INTO projects (id, org_id, name, deleted_at) VALUES ($1, org_id_of('secrets-org'), 'p', now())`, other.ProjectID())
	require.NoError(t, err)
	_, _, err = q.RotateProjectWebhookSecret(ctx, other, 0)
	require.ErrorIs(t, err, store.ErrProjectNotFound, "a deleted project")
}

// A secret that cannot be opened is an error and never reads as none, which would send a delivery unsigned.
func TestEVT136_AProjectWebhookSecretThatDoesNotOpenIsAnError(t *testing.T) {
	ctx := context.Background()
	q, scope := secretProject(t)
	_, other := secretProject(t)
	secret, _, err := q.RotateProjectWebhookSecret(ctx, scope, 0)
	require.NoError(t, err)

	for name, key := range map[string]string{"another key": strings.Repeat("f", 32), "no key": ""} {
		wrong := store.New(testDB.Pool)
		wrong.SetSecretEncryptionKey(key)
		current, _, _, err := wrong.OpenProjectWebhookSecrets(ctx, scope)
		require.Error(t, err, name)
		assert.Empty(t, current, name)
	}
	_, _, err = store.New(testDB.Pool).RotateProjectWebhookSecret(ctx, scope, 0)
	require.Error(t, err, "nothing is stored in plain text")

	rotated := store.New(testDB.Pool)
	rotated.SetSecretEncryptionKey(strings.Repeat("f", 32))
	rotated.SetOldSecretEncryptionKeys([]string{webhookSecretKey})
	current, _, _, err := rotated.OpenProjectWebhookSecrets(ctx, scope)
	require.NoError(t, err)
	assert.Equal(t, string(secret.Reveal()), current, "a key of before still opens it")

	_, err = testDB.Pool.Exec(ctx, `INSERT INTO project_webhook_secrets (project_id, secret)
		SELECT $2, secret FROM project_webhook_secrets WHERE project_id = $1`, scope.ProjectID(), other.ProjectID())
	require.NoError(t, err)
	_, _, _, err = q.OpenProjectWebhookSecrets(ctx, other)
	require.Error(t, err, "a secret copied from another project")
}

// Two first calls make one secret, and the later of them keeps the other's for its grace.
func TestEVT136_TwoFirstRotationsLoseNoSecret(t *testing.T) {
	ctx := context.Background()
	q, scope := secretProject(t)
	made := make(chan string, 2)
	group := tasks.New(t)
	for range 2 {
		group.Go(func() {
			secret, _, err := q.RotateProjectWebhookSecret(ctx, scope, time.Hour)
			assert.NoError(t, err)
			made <- string(secret.Reveal())
		})
	}
	group.Wait()
	current, previous, _, err := q.OpenProjectWebhookSecrets(ctx, scope)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{<-made, <-made}, []string{current, previous})
}

func isolationProjectWebhookSecret(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	q.SetSecretEncryptionKey(webhookSecretKey)
	_, _, err := q.RotateProjectWebhookSecret(ctx, owner, 0)
	require.NoError(t, err)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetProjectWebhookSecretDates(ctx, scope)
			if errors.Is(err, store.ErrProjectWebhookSecretNotFound) {
				return false, nil
			}
			return err == nil, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, _, err := q.RotateProjectWebhookSecret(ctx, scope, 0)
			return err
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}
