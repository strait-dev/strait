package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// ACC-265: a browser cannot send a header with an event stream, so a stream token in the query opens the streams of
// a run. It opens only what its project, environment and scopes allow, and a long-lived key never works there.
func TestACC265_AStreamTokenOpensTheStreamsOfARun(t *testing.T) {
	t.Parallel()
	f := newSSEFixture(t, time.Second)
	mock, ok := f.server.store.(*APIStoreMock)
	require.True(t, ok)
	mock.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
		return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: "env-1"}, nil
	}
	reads := []string{domain.ScopeRunsRead}
	signed := func(t *testing.T, project, environment string, scopes []string, lifetime time.Duration) string {
		t.Helper()
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, SSETokenClaims{
			Issuer: sseTokenIssuer, Subject: project,
			IssuedAt: jwt.NewNumericDate(time.Now()), ExpiresAt: jwt.NewNumericDate(time.Now().Add(lifetime)),
			ProjectID: project, EnvironmentID: environment, Scopes: scopes,
		}).SignedString([]byte(testJWTSigningKey))
		require.NoError(t, err)
		return token
	}
	cases := []struct {
		name  string
		token string
		want  int
	}{
		{"a token of the project", signed(t, "proj-1", "", reads, time.Minute), http.StatusOK},
		{"a token of the environment", signed(t, "proj-1", "env-1", reads, time.Minute), http.StatusOK},
		{"a token of another project", signed(t, "proj-2", "", reads, time.Minute), http.StatusNotFound},
		{"a token of another environment", signed(t, "proj-1", "env-2", reads, time.Minute), http.StatusNotFound},
		{"a token without the scope", signed(t, "proj-1", "", []string{domain.ScopeJobsRead}, time.Minute), http.StatusForbidden},
		{"an expired token", signed(t, "proj-1", "", reads, -time.Minute), http.StatusUnauthorized},
		{"an api key", streamRawKey, http.StatusUnauthorized},
	}
	for _, route := range []string{"stream", "stream/logs", "stream/chunks"} {
		for _, tc := range cases {
			t.Run("ACC-265 "+route+", "+tc.name, func(t *testing.T) {
				t.Parallel()
				request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, f.url+"/v1/runs/run-1/"+route+"?token="+tc.token, http.NoBody)
				require.NoError(t, err)
				response, err := http.DefaultClient.Do(request)
				require.NoError(t, err)
				defer func() { _ = response.Body.Close() }()
				assert.Equal(t, tc.want, response.StatusCode)
			})
		}
	}
}
