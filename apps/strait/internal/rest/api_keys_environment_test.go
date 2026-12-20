package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleCreateAPIKey_EnvironmentAndAdminScopeRules(t *testing.T) {
	t.Parallel()
	callerCtx := func() context.Context {
		ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAll})
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
		return ctx
	}
	newStore := func(env *domain.Environment, envErr error) (*APIStoreMock, *int) {
		created := new(int)
		return &APIStoreMock{
			GetEnvironmentFunc: func(_ context.Context, _ store.TenantScope, _ string) (*domain.Environment, error) {
				return env, envErr
			},
			GetProjectQuotaFunc: func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
				return nil, nil
			},
			CreateAPIKeyFunc: func(_ context.Context, key *domain.APIKey) error {
				*created++
				key.ID = "key-1"
				return nil
			},
		}, created
	}

	t.Run("a key bound to the project's environment is accepted", func(t *testing.T) {
		t.Parallel()
		ms, created := newStore(&domain.Environment{ID: "env-prod", ProjectID: "proj-1"}, nil)
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		expires := 30
		_, err := srv.handleCreateAPIKey(callerCtx(), &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
			ProjectID: "proj-1", Name: "env key", EnvironmentID: "env-prod", Scopes: []string{domain.PermissionJobsRead}, ExpiresIn: &expires,
		}})
		require.NoError(t, err)
		assert.Equal(t, 1, *created)
	})

	t.Run("an environment of another project is refused", func(t *testing.T) {
		t.Parallel()
		ms, created := newStore(&domain.Environment{ID: "env-prod", ProjectID: "proj-other"}, nil)
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		_, err := srv.handleCreateAPIKey(callerCtx(), &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
			ProjectID: "proj-1", Name: "env key", EnvironmentID: "env-prod", Scopes: []string{domain.PermissionJobsRead},
		}})
		require.True(t, isHumaStatusError(err, http.StatusNotFound), "got %v", err)
		assert.Zero(t, *created)
	})

	t.Run("a missing environment is refused", func(t *testing.T) {
		t.Parallel()
		ms, created := newStore(nil, store.ErrEnvironmentNotFound)
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		_, err := srv.handleCreateAPIKey(callerCtx(), &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
			ProjectID: "proj-1", Name: "env key", EnvironmentID: "env-missing", Scopes: []string{domain.PermissionJobsRead},
		}})
		require.True(t, isHumaStatusError(err, http.StatusNotFound), "got %v", err)
		assert.Zero(t, *created)
	})

	for _, scope := range []string{
		domain.PermissionAll, domain.PermissionAPIKeysManage, domain.PermissionRBACManage, domain.PermissionProjectsManage,
	} {
		t.Run("admin scope "+scope+" is refused on an environment-bound key", func(t *testing.T) {
			t.Parallel()
			ms, created := newStore(&domain.Environment{ID: "env-prod", ProjectID: "proj-1"}, nil)
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			_, err := srv.handleCreateAPIKey(callerCtx(), &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
				ProjectID: "proj-1", Name: "env admin", EnvironmentID: "env-prod", Scopes: []string{scope},
			}})
			require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
			assert.Zero(t, *created)
		})
	}
}

func TestOrgAPIKeyListRefusesEnvironmentBoundKeys(t *testing.T) {
	t.Parallel()
	srv := &Server{}
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAPIKeysManage})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxOrgIDKey, "org-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-1")

	err := srv.requireOrgAPIKeyListAccess(ctx, "org-1")
	require.True(t, isHumaStatusError(err, http.StatusForbidden), "got %v", err)
}
