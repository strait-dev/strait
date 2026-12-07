//go:build integration

package projects_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"strait/internal/crypto"
	"strait/internal/crypto/keyprovidertest"
	"strait/internal/domain"
	"strait/internal/projects"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unreachableKeys keeps its provider's name and fails every key call, like a
// key store that is down.
type unreachableKeys struct{ crypto.KeyProvider }

func (unreachableKeys) NewDataKey(context.Context, crypto.KeyScope) (crypto.DataKey, error) {
	return crypto.DataKey{}, crypto.ErrKeyStoreUnavailable
}

func (unreachableKeys) UnwrapDataKey(context.Context, crypto.KeyScope, crypto.WrappedKey) (crypto.Secret, error) {
	return crypto.Secret{}, crypto.ErrKeyStoreUnavailable
}

func (f serviceFixture) envelope(t *testing.T, secretID string) (envelope []byte, keyVersion string) {
	t.Helper()
	require.NoError(t, f.db.Pool.QueryRow(t.Context(),
		`SELECT value_sealed, key_version FROM secrets WHERE id = $1`, secretID).Scan(&envelope, &keyVersion))
	return envelope, keyVersion
}

func newSecret(name, value string) *domain.JobSecret {
	return &domain.JobSecret{SecretKey: name, Value: domain.NewSecretValue([]byte(value))}
}

func TestSecretsAtRest(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	_, scope := f.createProject(t, "org-secrets", "Sealed")

	t.Run("DB-055 a stored secret is opaque to every default read", func(t *testing.T) {
		secret := newSecret("API_KEY", "plaintext-canary")
		require.NoError(t, f.svc.CreateSecret(ctx, scope, secret))
		assert.Empty(t, secret.Value.Reveal(), "the value does not come back from a write")

		envelope, keyVersion := f.envelope(t, secret.ID)
		assert.NotContains(t, string(envelope), "plaintext-canary")
		assert.NotEmpty(t, keyVersion)
		read, err := f.svc.Secret(ctx, scope, secret.ID)
		require.NoError(t, err)
		listed, err := f.svc.ListSecrets(ctx, scope, "", "", 10, nil)
		require.NoError(t, err)
		assert.Empty(t, read.Value.Reveal())
		require.Len(t, listed, 1)
		assert.Empty(t, listed[0].Value.Reveal())

		held := domain.NewSecretValue([]byte("plaintext-canary"))
		encoded, err := json.Marshal(struct{ Value domain.SecretValue }{Value: held})
		require.NoError(t, err)
		printed := fmt.Sprintf("%s %v %+v %#v", held, held, held, held) + string(encoded)
		assert.NotContains(t, printed, "plaintext-canary")
		assert.Contains(t, fmt.Sprint(held), "[sealed]")
	})

	t.Run("PROJ-058 every secret has a data key of its own", func(t *testing.T) {
		first, second := newSecret("FIRST", "same-value"), newSecret("SECOND", "same-value")
		require.NoError(t, f.svc.CreateSecret(ctx, scope, first))
		require.NoError(t, f.svc.CreateSecret(ctx, scope, second))

		wrapped := func(id string) []byte {
			envelope, _ := f.envelope(t, id)
			sealed, err := projects.ParseSealed(envelope)
			require.NoError(t, err)
			return sealed.WrappedKey
		}
		assert.NotEmpty(t, wrapped(first.ID))
		assert.NotEqual(t, wrapped(first.ID), wrapped(second.ID))
	})

	t.Run("PROJ-070 an update after a key rotation keeps only the new version", func(t *testing.T) {
		oldKey, newKey := keyprovidertest.RandomLocalKey(t), keyprovidertest.RandomLocalKey(t)
		before, err := crypto.NewLocalKeyProvider(oldKey)
		require.NoError(t, err)
		rotated, err := crypto.NewLocalKeyProvider(newKey, oldKey)
		require.NoError(t, err)
		retired, err := crypto.NewLocalKeyProvider(newKey)
		require.NoError(t, err)
		job := f.createJob(t, scope.ProjectID(), "", "")
		secret := newSecret("ROTATED", "old-value")
		secret.JobID, secret.Environment = job.ID, f.environmentID(t, scope.ProjectID(), "production")
		require.NoError(t, projects.NewService(storeSealingWith(f.db, before)).CreateSecret(ctx, scope, secret))
		_, oldVersion := f.envelope(t, secret.ID)

		updated, err := projects.NewService(storeSealingWith(f.db, rotated)).
			UpdateSecret(ctx, scope, secret.ID, crypto.NewSecret([]byte("new-value")))

		require.NoError(t, err)
		_, newVersion := f.envelope(t, secret.ID)
		assert.NotEqual(t, oldVersion, newVersion)
		assert.Equal(t, newVersion, updated.KeyVersion)
		assert.Equal(t, 1, f.count(t, `SELECT COUNT(*) FROM secrets WHERE name = 'ROTATED'`))
		// With the old key gone, only a value sealed under the new one opens.
		opened, err := projects.NewService(storeSealingWith(f.db, retired)).OpenJobSecrets(ctx, scope, job.ID, "")
		require.NoError(t, err)
		require.Len(t, opened, 1)
		assert.Equal(t, "new-value", string(opened[0].Value.Reveal()))
	})

	t.Run("PROJ-074 secret failures are typed", func(t *testing.T) {
		missing := uuid.Must(uuid.NewV7()).String()
		_, err := f.svc.Secret(ctx, scope, missing)
		require.ErrorIs(t, err, projects.ErrSecretNotFound)
		require.ErrorIs(t, f.svc.DeleteSecret(ctx, scope, missing), projects.ErrSecretNotFound)

		require.NoError(t, f.svc.CreateSecret(ctx, scope, newSecret("TWICE", "a")))
		assert.ErrorIs(t, f.svc.CreateSecret(ctx, scope, newSecret("TWICE", "b")), projects.ErrSecretExists)
	})
}

func TestJobSecrets(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	project, scope := f.createProject(t, "org-dispatch", "Dispatch")
	production := f.environmentID(t, project.ID, "production")
	staging := f.environmentID(t, project.ID, "staging")

	add := func(t *testing.T, jobID, environmentID, name, value string) {
		t.Helper()
		secret := newSecret(name, value)
		secret.JobID, secret.Environment = jobID, environmentID
		require.NoError(t, f.svc.CreateSecret(ctx, scope, secret))
	}
	values := func(t *testing.T, jobID, environment string) map[string]string {
		t.Helper()
		opened, err := f.svc.OpenJobSecrets(ctx, scope, jobID, environment)
		require.NoError(t, err)
		out := make(map[string]string, len(opened))
		for _, s := range opened {
			out[s.SecretKey] = string(s.Value.Reveal())
		}
		return out
	}

	t.Run("a dispatch carries the secrets of its environment, else production's", func(t *testing.T) {
		job := f.createJob(t, project.ID, "", "")
		add(t, job.ID, production, "KEY", "production-value")
		add(t, job.ID, staging, "KEY", "staging-value")

		assert.Equal(t, map[string]string{"KEY": "production-value"}, values(t, job.ID, ""))
		assert.Equal(t, map[string]string{"KEY": "staging-value"}, values(t, job.ID, staging))

		pinned := f.createJob(t, project.ID, staging, "")
		add(t, pinned.ID, staging, "KEY", "pinned-value")
		assert.Equal(t, map[string]string{"KEY": "pinned-value"}, values(t, pinned.ID, production))
	})

	t.Run("a secret cannot name another project's job", func(t *testing.T) {
		other, _ := f.createProject(t, "org-dispatch", "Neighbour")
		foreign := f.createJob(t, other.ID, "", "")
		secret := newSecret("KEY", "value")
		secret.JobID = foreign.ID

		require.Error(t, f.svc.CreateSecret(ctx, scope, secret))
		assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM secrets WHERE scope_id = $1`, foreign.ID))
	})

	t.Run("PROJ-062 a key store outage is a typed error and opens nothing", func(t *testing.T) {
		job := f.createJob(t, project.ID, "", "")
		add(t, job.ID, production, "ONE", "1")
		add(t, job.ID, production, "TWO", "2")
		local, err := crypto.NewLocalKeyProvider(keyprovidertest.RandomLocalKey(t))
		require.NoError(t, err)
		down := projects.NewService(storeSealingWith(f.db, unreachableKeys{KeyProvider: local}))

		opened, err := down.OpenJobSecrets(ctx, scope, job.ID, "")

		require.ErrorIs(t, err, projects.ErrOpenUnavailable)
		assert.Empty(t, opened, "a run never starts with some of its secrets")
		err = down.CreateSecret(ctx, scope, newSecret("THREE", "3"))
		require.ErrorIs(t, err, projects.ErrSealUnavailable)
		assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM secrets WHERE name = 'THREE'`))
	})
}
