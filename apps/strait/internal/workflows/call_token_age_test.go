package workflows

import (
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The call token of a workflow call is checked on its age as a job's run token is (ACC-086): an expired token, one
// with no expiry, and one signed with another key are refused before the store; one that expires in a second still
// works. A token of an older claim is no use either: it passes here, and the save statement finds no attempt with
// its claim (TestConform_EndWorkflowCall_WaitingRaisesTheClaim in internal/store).
func TestStepRoutes_OldCallTokens_ACC086(t *testing.T) {
	t.Parallel()
	now := time.Now()
	claims := CallToken{ProjectID: httpProject, EnvironmentID: "env"}
	claims.Subject, claims.Attempt, claims.Claim = httpRun, 1, 3
	sign := func(t *testing.T, key string, issued, expires time.Time) string {
		t.Helper()
		token, err := SignCallToken(key, claims, issued, expires)
		require.NoError(t, err)
		return token
	}

	for _, c := range []struct {
		name  string
		token func(t *testing.T) string
		want  int
	}{
		{"ACC-086 a call token that expired a second ago is refused", func(t *testing.T) string {
			t.Helper()
			return sign(t, httpKey, now.Add(-time.Hour), now.Add(-time.Second))
		}, http.StatusUnauthorized},
		{"ACC-086 a call token that expires in a second works", func(t *testing.T) string {
			t.Helper()
			// Signed when the subtest runs, not when the test began: a parallel subtest may wait for a free slot
			// longer than the token lives.
			signed := time.Now()
			return sign(t, httpKey, signed, signed.Add(time.Second+500*time.Millisecond))
		}, http.StatusOK},
		{"ACC-086 a call token with no expiry is refused", func(t *testing.T) string {
			t.Helper()
			open := claims
			open.Issuer, open.Workflow, open.IssuedAt = domain.RunTokenIssuer, true, jwt.NewNumericDate(now)
			token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, open).SignedString([]byte(httpKey))
			require.NoError(t, err)
			return token
		}, http.StatusUnauthorized},
		{"ACC-086 a call token signed with another key is refused", func(t *testing.T) string {
			t.Helper()
			return sign(t, "another signing key of 32 bytes!!", now, now.Add(time.Hour))
		}, http.StatusUnauthorized},
		{"ACC-086 a call token signed with none is refused", func(t *testing.T) string {
			t.Helper()
			open := claims
			open.Issuer, open.Workflow, open.ExpiresAt = domain.RunTokenIssuer, true, jwt.NewNumericDate(now.Add(time.Hour))
			token, err := jwt.NewWithClaims(jwt.SigningMethodNone, open).SignedString(jwt.UnsafeAllowNoneSignatureType)
			require.NoError(t, err)
			return token
		}, http.StatusUnauthorized},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			store := &fakeStepStore{}
			rec := postSave(t, stepRouter(store), httpRun, c.token(t), "")
			assert.Equal(t, c.want, rec.Code, rec.Body.String())
			if c.want != http.StatusOK {
				assert.Empty(t, store.saved, "a refused token reaches no store")
			}
		})
	}
}
