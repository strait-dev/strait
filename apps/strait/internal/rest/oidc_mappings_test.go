package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const machineTestProject = "44444444-4444-4444-4444-444444444444"

// machineRequest serves one request with a token of the trusted issuer that
// carries the given claims and holds no project role.
func machineRequest(t *testing.T, ms *APIStoreMock, claims jwt.MapClaims, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	key, pubPEM := mustOIDCKeyPair(t)
	claims["sub"] = "client-1"
	claims["iss"] = "https://issuer.test"
	claims["aud"] = "aud-test"
	claims["exp"] = time.Now().Add(time.Hour).Unix()
	signed, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
	require.NoError(t, err)

	ms.UserHasProjectAccessFunc = func(context.Context, string, string) (bool, error) { return false, nil }
	r := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+signed)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Project-Id", machineTestProject)
	w := httptest.NewRecorder()
	oidcProjectTestServer(t, pubPEM, ms).ServeHTTP(w, r)
	return w
}

func machineStore(permissions ...string) *APIStoreMock {
	return &APIStoreMock{
		ListOIDCClaimMappingsFunc: func(context.Context, store.ProjectScope) ([]domain.OIDCClaimMapping, error) {
			return []domain.OIDCClaimMapping{{
				ProjectID: machineTestProject, ClaimName: "azp", ClaimValue: "deploy-bot", RolePermissions: permissions,
			}}, nil
		},
		QueueStatsFunc: func(context.Context) (*store.QueueStats, error) { return &store.QueueStats{}, nil },
	}
}

func TestMachineRequests(t *testing.T) {
	t.Parallel()
	mapped := func() jwt.MapClaims { return jwt.MapClaims{"azp": "deploy-bot"} }

	t.Run("ACC-082 a mapped token reaches what its mapping permits", func(t *testing.T) {
		t.Parallel()
		w := machineRequest(t, machineStore(domain.PermissionStatsRead), mapped(), http.MethodGet, "/v2/stats", "")

		assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})

	t.Run("ACC-082 and nothing more", func(t *testing.T) {
		t.Parallel()
		w := machineRequest(t, machineStore(domain.PermissionJobsRead), mapped(), http.MethodGet, "/v2/stats", "")

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})

	t.Run("ACC-082 an unmapped token is denied", func(t *testing.T) {
		t.Parallel()
		w := machineRequest(t, machineStore(domain.PermissionStatsRead), jwt.MapClaims{"azp": "other-bot"}, http.MethodGet, "/v2/stats", "")

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})

	t.Run("ACC-082 a removed member's token is denied", func(t *testing.T) {
		t.Parallel()
		ms := machineStore(domain.PermissionStatsRead)
		ms.HasOrgMembershipRecordFunc = func(_ context.Context, _ store.ProjectScope, userID string) (bool, error) {
			return userID == "client-1", nil
		}

		w := machineRequest(t, ms, mapped(), http.MethodGet, "/v2/stats", "")

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})

	t.Run("a machine token never grants itself a role", func(t *testing.T) {
		t.Parallel()
		ms := machineStore(domain.PermissionAll)
		ms.GetOrgMembershipFunc = func(context.Context, store.ProjectScope, string) (domain.OrgMembership, error) {
			return domain.OrgMembership{OrgID: "org-1", Role: domain.OrgRoleOwner}, nil
		}

		w := machineRequest(t, ms, mapped(), http.MethodPost, selfGrantPath, `{"role_id":"role-admin"}`)

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
		assert.Empty(t, ms.AssignMemberRoleCalls())
	})

	t.Run("an admin mapping gives a machine no way to manage mappings", func(t *testing.T) {
		t.Parallel()
		w := machineRequest(t, machineStore(domain.PermissionAll), mapped(), http.MethodPost, "/v2/oidc-mappings",
			`{"claim_name":"sub","claim_value":"client-1","role_id":"role-admin"}`)

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})
}

func TestOIDCMappingRoutes(t *testing.T) {
	t.Parallel()
	serve := func(t *testing.T, ms *APIStoreMock, body string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		newTestServer(t, ms, &mockQueue{}, nil).ServeHTTP(w,
			authedProjectRequest(http.MethodPost, "/v2/oidc-mappings", body, machineTestProject))
		return w
	}
	roleStore := func(created *[]domain.OIDCClaimMapping) *APIStoreMock {
		return &APIStoreMock{
			GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
				return &domain.ProjectRole{ID: id, ProjectID: machineTestProject, Permissions: []string{domain.PermissionJobsRead}}, nil
			},
			CreateOIDCClaimMappingFunc: func(_ context.Context, _ store.ProjectScope, mapping *domain.OIDCClaimMapping) error {
				*created = append(*created, *mapping)
				return nil
			},
		}
	}

	t.Run("ACC-082 a mapping is stored with the caller's choice", func(t *testing.T) {
		t.Parallel()
		var created []domain.OIDCClaimMapping

		w := serve(t, roleStore(&created), `{"claim_name":"azp","claim_value":"deploy-bot","role_id":"role-1"}`)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.Len(t, created, 1)
		assert.Equal(t, "deploy-bot", created[0].ClaimValue)
	})

	for name, body := range map[string]string{
		"a claim every token carries":   `{"claim_name":"aud","claim_value":"aud-test","role_id":"role-1"}`,
		"a scope no machine may hold":   `{"claim_name":"azp","claim_value":"b","role_id":"role-1","scopes":["rbac:manage"]}`,
		"an unknown scope":              `{"claim_name":"azp","claim_value":"b","role_id":"role-1","scopes":["root"]}`,
		"scopes the role does not hold": `{"claim_name":"azp","claim_value":"b","role_id":"role-1","scopes":["jobs:write"]}`,
	} {
		t.Run("refused: "+name, func(t *testing.T) {
			t.Parallel()
			var created []domain.OIDCClaimMapping

			w := serve(t, roleStore(&created), body)

			assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			assert.Empty(t, created)
		})
	}
}
