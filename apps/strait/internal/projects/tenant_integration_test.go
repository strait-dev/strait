//go:build integration

package projects_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

func TestTenantScope(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	owner, ownerScope := f.createProject(t, "org-owner", "Owner")
	_, intruder := f.createProject(t, "org-intruder", "Intruder")

	environment := &domain.Environment{Name: "QA", Slug: "qa", Variables: map[string]string{"TOKEN": "owner-value"}}
	require.NoError(t, f.svc.CreateEnvironment(ctx, ownerScope, environment))
	secret := &domain.JobSecret{
		SecretKey: "API_KEY", Environment: environment.ID, Value: domain.NewSecretValue([]byte("owner-value")),
	}
	require.NoError(t, f.svc.CreateSecret(ctx, ownerScope, secret))
	inEnvironment, err := store.NewScope(owner.ID, environment.ID)
	require.NoError(t, err)
	connection := &domain.Connection{Provider: "github", ExternalAccountID: "owner-account"}
	require.NoError(t, f.connections.Connect(ctx, inEnvironment, connection, crypto.NewSecret([]byte("token"))))
	description := "owner only"
	require.NoError(t, f.svc.UpdateSettings(ctx, ownerScope, domain.ProjectSettingsPatch{
		Preferences: &domain.ProjectPreferences{Description: description},
	}))

	snapshot := func(t *testing.T) string {
		t.Helper()
		var rows string
		require.NoError(t, f.db.Pool.QueryRow(ctx, `
			SELECT concat_ws(' ',
				(SELECT string_agg(to_jsonb(e)::text, ' ' ORDER BY e.id) FROM environments e WHERE project_id = $1),
				(SELECT string_agg(to_jsonb(s)::text, ' ' ORDER BY s.id) FROM secrets s WHERE project_id = $1),
				(SELECT string_agg(to_jsonb(c)::text, ' ' ORDER BY c.id) FROM connections c WHERE project_id = $1),
				(SELECT to_jsonb(p)::text FROM project_settings p WHERE project_id = $1))`,
			owner.ID).Scan(&rows))
		return rows
	}
	before := snapshot(t)

	t.Run("PROJ-073 environments are reachable only from their project", func(t *testing.T) {
		_, err := f.svc.Environment(ctx, intruder, environment.ID)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		listed, err := f.svc.ListEnvironments(ctx, intruder, 50, nil)
		require.NoError(t, err)
		for _, env := range listed {
			assert.NotEqual(t, owner.ID, env.ProjectID)
		}
		_, err = f.svc.OpenVariables(ctx, intruder, environment.ID)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		_, err = f.svc.VariableNames(ctx, intruder, environment.ID)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		err = f.svc.UpdateEnvironment(ctx, intruder, &domain.Environment{ID: environment.ID, Name: "x", Slug: "x"})
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		_, err = f.svc.ArchiveEnvironment(ctx, intruder, environment.ID)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		require.ErrorIs(t, f.svc.DeleteEnvironment(ctx, intruder, environment.ID), projects.ErrEnvironmentNotFound)
		assert.Equal(t, before, snapshot(t))
	})

	t.Run("PROJ-073 secrets are reachable only from their project", func(t *testing.T) {
		_, err := f.svc.Secret(ctx, intruder, secret.ID)
		require.ErrorIs(t, err, projects.ErrSecretNotFound)
		listed, err := f.svc.ListSecrets(ctx, intruder, "", environment.ID, 50, nil)
		require.NoError(t, err)
		assert.Empty(t, listed)
		_, err = f.svc.UpdateSecret(ctx, intruder, secret.ID, crypto.NewSecret([]byte("taken")))
		require.ErrorIs(t, err, projects.ErrSecretNotFound)
		require.ErrorIs(t, f.svc.DeleteSecret(ctx, intruder, secret.ID), projects.ErrSecretNotFound)
		err = f.svc.CreateSecret(ctx, intruder, &domain.JobSecret{
			SecretKey: "PLANTED", Environment: environment.ID, Value: domain.NewSecretValue([]byte("v")),
		})
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		assert.Equal(t, before, snapshot(t))
	})

	t.Run("PROJ-073 connections and settings are reachable only from their project", func(t *testing.T) {
		_, err := f.connections.Get(ctx, intruder, connection.ID)
		require.ErrorIs(t, err, projects.ErrConnectionNotFound)
		_, err = f.connections.Tokens(ctx, intruder, connection.ID)
		require.ErrorIs(t, err, projects.ErrConnectionNotFound)
		listed, err := f.connections.List(ctx, intruder, 50, nil)
		require.NoError(t, err)
		assert.Empty(t, listed)
		require.ErrorIs(t, f.connections.Revoke(ctx, intruder, connection.ID), projects.ErrConnectionNotFound)
		planted, err := store.NewScope(intruder.ProjectID(), environment.ID)
		require.NoError(t, err)
		err = f.connections.Connect(ctx, planted,
			&domain.Connection{Provider: "github", ExternalAccountID: "planted"}, crypto.NewSecret([]byte("t")))
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		settings, err := f.svc.Settings(ctx, intruder)
		require.NoError(t, err)
		assert.NotEqual(t, description, settings.Preferences.Description)
		assert.Equal(t, before, snapshot(t))
	})

	t.Run("PROJ-073 an environment scope sees only its environment", func(t *testing.T) {
		elsewhere, err := store.NewScope(owner.ID, f.environmentID(t, owner.ID, "production"))
		require.NoError(t, err)

		_, err = f.svc.Secret(ctx, elsewhere, secret.ID)
		require.ErrorIs(t, err, projects.ErrSecretNotFound)
		_, err = f.svc.Environment(ctx, elsewhere, environment.ID)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		_, err = f.connections.Get(ctx, elsewhere, connection.ID)
		require.ErrorIs(t, err, projects.ErrConnectionNotFound)
		assert.Equal(t, before, snapshot(t))
	})
}
