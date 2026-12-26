package rest

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The scope claim of a token is a ceiling on the role of a person and on the mapping of a machine.
// Only a token without the claim has no ceiling: one whose claim names no Strait scope allows nothing.
func TestOIDCScopeClaimIsACeiling_ACC081(t *testing.T) {
	t.Parallel()
	key, pubPEM := mustOIDCKeyPair(t)
	const projectID = "0190c7b2-0000-7000-8000-00000000abcd"
	ms := &APIStoreMock{
		UserHasProjectAccessFunc: func(_ context.Context, userID, _ string) (bool, error) { return userID == "person", nil },
		GetUserPermissionsFunc: func(context.Context, string, string) ([]string, error) {
			return []string{domain.PermissionStatsRead}, nil
		},
		ListOIDCClaimMappingsFunc: func(context.Context, store.ProjectScope) ([]domain.OIDCClaimMapping, error) {
			return []domain.OIDCClaimMapping{{
				ProjectID: projectID, ClaimName: "azp", ClaimValue: "bot", RolePermissions: []string{domain.PermissionStatsRead},
			}}, nil
		},
		HasOrgMembershipRecordFunc: func(context.Context, store.ProjectScope, string) (bool, error) { return false, nil },
		QueueStatsFunc:             func(context.Context) (*store.QueueStats, error) { return &store.QueueStats{}, nil },
	}
	srv := oidcProjectTestServer(t, pubPEM, ms)

	for _, tt := range []struct {
		name  string
		scope jwt.MapClaims
		want  int
	}{
		{"missing", jwt.MapClaims{}, http.StatusOK},
		{"null, which is a missing claim", jwt.MapClaims{"scope": nil}, http.StatusOK},
		{"the permission", jwt.MapClaims{"scope": "openid " + domain.PermissionStatsRead}, http.StatusOK},
		{"another permission", jwt.MapClaims{"scope": domain.PermissionJobsRead}, http.StatusForbidden},
		{"no Strait scope", jwt.MapClaims{"scope": "openid"}, http.StatusForbidden},
		{"blank", jwt.MapClaims{"scope": " "}, http.StatusForbidden},
		{"empty", jwt.MapClaims{"scope": ""}, http.StatusForbidden},
		{"a list", jwt.MapClaims{"scope": []string{domain.PermissionStatsRead}}, http.StatusUnauthorized},
		{"a number", jwt.MapClaims{"scope": 1}, http.StatusUnauthorized},
	} {
		for _, subject := range []string{"person", "machine"} {
			t.Run("ACC-081 "+subject+" with scope claim "+tt.name, func(t *testing.T) {
				t.Parallel()
				claims := jwt.MapClaims{
					"sub": subject, "azp": "bot", "iss": "https://issuer.test", "aud": "aud-test",
					"exp": time.Now().Add(time.Hour).Unix(),
				}
				maps.Copy(claims, tt.scope)
				token, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
				require.NoError(t, err)
				r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/stats", nil)
				r.Header.Set("Authorization", "Bearer "+token)
				r.Header.Set("X-Project-Id", projectID)
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, r)
				assert.Equal(t, tt.want, w.Code, w.Body.String())
			})
		}
	}
}
