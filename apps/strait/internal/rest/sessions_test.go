//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	sessTestProject = "22222222-2222-2222-2222-222222222222"
	sessTestUser    = "user-session"
)

// sessIssuer is a dashboard that signs session tokens.
type sessIssuer struct {
	key    *rsa.PrivateKey
	server *httptest.Server
}

func newSessIssuer(t *testing.T) sessIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "use": "sig", "kid": "dash-1",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}}))
	}))
	t.Cleanup(server.Close)
	return sessIssuer{key: key, server: server}
}

func (i sessIssuer) token(t *testing.T, issued time.Time) string {
	t.Helper()
	return i.sign(t, issued, "")
}

// sign issues a session token that names projectID, unless it is empty.
func (i sessIssuer) sign(t *testing.T, issued time.Time, projectID string) string {
	t.Helper()
	return i.signFor(t, sessTestUser, issued, projectID)
}

func (i sessIssuer) signFor(t *testing.T, userID string, issued time.Time, projectID string) string {
	t.Helper()
	claims := jwt.MapClaims{
		"iss": "https://dashboard.test", "aud": "strait-session",
		"sub": userID, "sid": "session-1", "token_use": "session",
		"iat": issued.Unix(), "exp": issued.Add(5 * time.Minute).Unix(),
	}
	if projectID != "" {
		claims["project_id"] = projectID
	}
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = "dash-1"
	signed, err := token.SignedString(i.key)
	require.NoError(t, err)
	return signed
}

func (i sessIssuer) serve(t *testing.T, ms *APIStoreMock, request *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
			SessionJWKSURL:      i.server.URL,
			SessionIssuer:       "https://dashboard.test",
			SessionAudience:     "strait-session",
		},
		Store: ms,
		Queue: &mockQueue{},
	})
	closeOnCleanup(t, srv)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, request)
	return w
}

func sessRequest(token, method, path, body string) *http.Request {
	r := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Project-Id", sessTestProject)
	return r
}

// sessStore holds a member of the project's organization with the admin role.
func sessStore() *APIStoreMock {
	return &APIStoreMock{
		GetOrgMembershipFunc: func(context.Context, store.ProjectScope, string) (domain.OrgMembership, error) {
			return domain.OrgMembership{OrgID: "org-1", Role: domain.OrgRoleOwner}, nil
		},
		GetMemberRoleFunc: func(context.Context, string, string) (*domain.ProjectMemberRole, error) {
			return &domain.ProjectMemberRole{ProjectID: sessTestProject, UserID: sessTestUser, RoleID: "role-admin"}, nil
		},
		GetUserPermissionsFunc: func(context.Context, string, string) ([]string, error) {
			return []string{domain.PermissionAll}, nil
		},
	}
}

func TestSessionRequests(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)

	t.Run("ACC-059 a session user reaches what their role permits", func(t *testing.T) {
		t.Parallel()
		w := issuer.serve(t, sessStore(), sessRequest(issuer.token(t, time.Now()), http.MethodGet, "/v2/roles", ""))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})

	t.Run("ACC-062 no response to a session sets a cookie, and each carries the security headers", func(t *testing.T) {
		t.Parallel()
		for _, issued := range []time.Time{time.Now(), time.Now().Add(-time.Hour)} {
			w := issuer.serve(t, sessStore(), sessRequest(issuer.token(t, issued), http.MethodGet, "/v2/roles", ""))

			assert.Empty(t, w.Header().Values("Set-Cookie"))
			assert.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
			assert.NotEmpty(t, w.Header().Get("Content-Security-Policy"))
		}
	})

	t.Run("ACC-060 an expired session is 401 even with the internal secret beside it", func(t *testing.T) {
		t.Parallel()
		request := sessRequest(issuer.token(t, time.Now().Add(-time.Hour)), http.MethodGet, "/v2/roles", "")
		request.Header.Set("X-Internal-Secret", "test-secret-value")

		w := issuer.serve(t, sessStore(), request)

		assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
	})

	t.Run("ACC-061 a revoked session is 401", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		ms.IsSessionRevokedFunc = func(_ context.Context, id string) (bool, error) { return id == "session-1", nil }

		w := issuer.serve(t, ms, sessRequest(issuer.token(t, time.Now()), http.MethodGet, "/v2/roles", ""))

		assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
	})

	t.Run("ACC-066 forged actor headers change nothing", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		var audited []domain.AuditEvent
		ms.AppendAuditEventsFunc = perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
			audited = append(audited, *event)
			return nil
		})
		request := sessRequest(issuer.token(t, time.Now()), http.MethodPost, "/v2/roles", `{"name":"deployer","permissions":["jobs:read"]}`)
		request.Header.Set("X-Actor-Id", "someone-else")
		request.Header.Set("X-Actor-Type", "api_key")
		request.Header.Set("X-Actor-Email", "forged@example.com")

		w := issuer.serve(t, ms, request)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.Len(t, audited, 1)
		assert.Equal(t, sessTestUser, audited[0].ActorID)
		assert.Equal(t, "user", audited[0].ActorType)
	})

	t.Run("ACC-127 an owner with no project role may only grant themselves one", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		ms.GetMemberRoleFunc = func(context.Context, string, string) (*domain.ProjectMemberRole, error) { return nil, nil }
		ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
			return &domain.ProjectRole{ID: id, ProjectID: sessTestProject}, nil
		}
		var assigned []domain.ProjectMemberRole
		ms.AssignMemberRoleFunc = func(_ context.Context, member *domain.ProjectMemberRole) error {
			assigned = append(assigned, *member)
			return nil
		}
		var audited []string
		ms.AppendAuditEventsFunc = perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
			audited = append(audited, event.Action)
			return nil
		})
		token := issuer.token(t, time.Now())

		refused := issuer.serve(t, ms, sessRequest(token, http.MethodGet, "/v2/roles", ""))
		granted := issuer.serve(t, ms, sessRequest(token, http.MethodPost, "/v2/members/self-grant", `{"role_id":"role-admin"}`))

		assert.Equal(t, http.StatusForbidden, refused.Code, refused.Body.String())
		require.Equal(t, http.StatusOK, granted.Code, granted.Body.String())
		require.Len(t, assigned, 1)
		assert.Equal(t, sessTestUser, assigned[0].UserID)
		assert.Equal(t, []string{domain.AuditActionPermissionGranted}, audited)
	})

	t.Run("ACC-061 only the internal secret revokes sessions", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		var revoked []string
		var until time.Time
		ms.RevokeSessionsFunc = func(_ context.Context, ids []string, expires time.Time) error {
			revoked, until = ids, expires
			return nil
		}

		bySession := issuer.serve(t, ms, sessRequest(issuer.token(t, time.Now()), http.MethodPost, "/v2/instance/sessions/revoke", `{"session_ids":["session-9"]}`))
		bySecret := issuer.serve(t, ms, authedRequest(http.MethodPost, "/v2/instance/sessions/revoke", `{"session_ids":["session-9"]}`))

		assert.Equal(t, http.StatusNotFound, bySession.Code, bySession.Body.String())
		require.Equal(t, http.StatusOK, bySecret.Code, bySecret.Body.String())
		assert.Equal(t, []string{"session-9"}, revoked)
		assert.Greater(t, time.Until(until), 5*time.Minute)
	})
}

func TestOIDCIssuerKeySet(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)

	t.Run("ACC-083 OIDC tokens are verified against the issuer's key set", func(t *testing.T) {
		t.Parallel()
		verifier, err := newOIDCVerifier(&config.Config{
			OIDCEnabled: true, OIDCIssuer: "https://idp.test", OIDCAudience: "strait-api", OIDCJWKSURL: issuer.server.URL,
		})
		require.NoError(t, err)
		sign := func(kid string) string {
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
				"iss": "https://idp.test", "aud": "strait-api", "sub": "machine-1",
				"exp": time.Now().Add(time.Minute).Unix(),
			})
			token.Header["kid"] = kid
			signed, err := token.SignedString(issuer.key)
			require.NoError(t, err)
			return signed
		}

		claims, err := verifier.verifyContext(context.Background(), sign("dash-1"))

		require.NoError(t, err)
		assert.Equal(t, "machine-1", claims.Subject)
		_, err = verifier.verifyContext(context.Background(), sign("not-published"))
		assert.Error(t, err)
	})
}

func TestSessionProject(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	unnamed := func(token, method, path, body string) *http.Request {
		r := sessRequest(token, method, path, body)
		r.Header.Del("X-Project-Id")
		return r
	}

	t.Run("without X-Project-Id the session's project is used", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()

		w := issuer.serve(t, ms, unnamed(issuer.sign(t, time.Now(), sessTestProject), http.MethodGet, "/v2/roles", ""))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotEmpty(t, ms.GetMemberRoleCalls())
		assert.Equal(t, sessTestProject, ms.GetMemberRoleCalls()[0].ProjectID)
	})

	t.Run("a session that names no project needs the header", func(t *testing.T) {
		t.Parallel()
		w := issuer.serve(t, sessStore(), unnamed(issuer.token(t, time.Now()), http.MethodGet, "/v2/roles", ""))

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})

	t.Run("a header naming a project the person is not in is refused", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		ms.GetOrgMembershipFunc = func(_ context.Context, scope store.ProjectScope, _ string) (domain.OrgMembership, error) {
			if scope.ProjectID() != sessTestProject {
				return domain.OrgMembership{OrgID: "org-2"}, nil
			}
			return domain.OrgMembership{OrgID: "org-1", Role: domain.OrgRoleOwner}, nil
		}
		request := sessRequest(issuer.sign(t, time.Now(), sessTestProject), http.MethodGet, "/v2/roles", "")
		request.Header.Set("X-Project-Id", "33333333-3333-3333-3333-333333333333")

		w := issuer.serve(t, ms, request)

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})

	t.Run("an owner grants themselves a role in the session's project", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		ms.GetMemberRoleFunc = func(context.Context, string, string) (*domain.ProjectMemberRole, error) { return nil, nil }
		ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
			return &domain.ProjectRole{ID: id, ProjectID: sessTestProject}, nil
		}

		w := issuer.serve(t, ms, unnamed(issuer.sign(t, time.Now(), sessTestProject), http.MethodPost, selfGrantPath, `{"role_id":"role-admin"}`))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Len(t, ms.AssignMemberRoleCalls(), 1)
		assert.Equal(t, sessTestProject, ms.AssignMemberRoleCalls()[0].M.ProjectID)
	})
}

func TestSessionOrganizationKeyList(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	// listing serves a person with this organization role in org-1 and no role in
	// the project.
	listing := func(t *testing.T, role domain.OrgRole, path string) (*httptest.ResponseRecorder, *APIStoreMock) {
		t.Helper()
		ms := sessStore()
		ms.GetOrgMembershipFunc = func(context.Context, store.ProjectScope, string) (domain.OrgMembership, error) {
			return domain.OrgMembership{OrgID: "org-1", Role: role}, nil
		}
		ms.GetMemberRoleFunc = func(context.Context, string, string) (*domain.ProjectMemberRole, error) { return nil, nil }
		ms.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) { return nil, nil }
		ms.ResolveOrgScopeFunc = func(_ context.Context, orgID string) (store.OrgScope, error) { return store.NewOrgScope(orgID) }
		ms.GetOrgRoleFunc = func(_ context.Context, org store.OrgScope, _ string) (domain.OrgRole, error) {
			if org.OrgID() != "org-1" {
				return "", nil
			}
			return role, nil
		}
		ms.ListAPIKeysByOrgFunc = func(_ context.Context, orgID string, _ int, _ *domain.PageCursor) ([]domain.APIKey, error) {
			return []domain.APIKey{{ID: "key-1", OrgID: orgID, KeyHash: "never-shown"}}, nil
		}
		return issuer.serve(t, ms, sessRequest(issuer.token(t, time.Now()), http.MethodGet, path, "")), ms
	}

	for _, role := range []domain.OrgRole{domain.OrgRoleOwner, domain.OrgRoleAdmin} {
		t.Run("an organization "+string(role)+" lists its keys", func(t *testing.T) {
			t.Parallel()
			w, _ := listing(t, role, "/v2/api-keys?organization_id=org-1")

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), `"key-1"`)
			assert.NotContains(t, w.Body.String(), "never-shown")
		})
	}

	for name, tc := range map[string]struct {
		role domain.OrgRole
		path string
	}{
		"a plain member":                         {domain.OrgRoleMember, "/v2/api-keys?organization_id=org-1"},
		"an owner asking for another org":        {domain.OrgRoleOwner, "/v2/api-keys?organization_id=org-2"},
		"an owner asking for the project's keys": {domain.OrgRoleOwner, "/v2/api-keys"},
		"an owner with an empty org_id":          {domain.OrgRoleOwner, "/v2/api-keys?organization_id="},
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			t.Parallel()
			w, ms := listing(t, tc.role, tc.path)

			assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			assert.Empty(t, ms.ListAPIKeysByOrgCalls())
			assert.Empty(t, ms.ListAPIKeysByProjectCalls())
		})
	}
}
