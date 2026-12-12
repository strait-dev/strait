package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
)

func TestDispatch_IncludesRunTokenIssuer_DISP070(t *testing.T) {
	t.Parallel()

	var token string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token = r.Header.Get("X-Run-Token")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exec := newTestExecutor(t, &mockExecutorStore{}, &mockExecQueue{}, time.Hour, srv.Client())
	exec.jwtSigningKey = "0123456789abcdef0123456789abcdef"
	run := testRun(1)
	run.ClaimGeneration = 4
	require.NoError(t, exec.dispatch(context.Background(), testJob(srv.URL, 1, 5), run))

	assertRunTokenIssuer(t, token, exec.jwtSigningKey)
	claims, err := straitcrypto.ParseRunToken(exec.jwtSigningKey, token, time.Now)
	require.NoError(t, err)
	require.EqualValues(t, 4, claims.Claim, "ACC-089 the token carries the claim of the run it was sent for")
}

func TestTracedDispatch_IncludesRunTokenIssuer(t *testing.T) {
	t.Parallel()

	var token string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token = r.Header.Get("X-Run-Token")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exec := newTestExecutor(t, &mockExecutorStore{}, &mockExecQueue{}, time.Hour, srv.Client())
	exec.jwtSigningKey = "abcdef0123456789abcdef0123456789"

	if _, _, err := exec.tracedDispatch(context.Background(), testJob(srv.URL, 1, 5), testRun(1)); err != nil {
		require.Failf(t, "test failure",

			"tracedDispatch: %v", err)
	}

	assertRunTokenIssuer(t, token, exec.jwtSigningKey)
}

func assertRunTokenIssuer(t *testing.T, token, signingKey string) {
	t.Helper()
	require.NotEmpty(t, token)

	claims := struct {
		jwt.RegisteredClaims

		Attempt int `json:"attempt,omitempty"`
	}{}
	parsed, err := jwt.ParseWithClaims(token, &claims, func(*jwt.Token) (any, error) {
		return []byte(signingKey), nil
	})
	require.NoError(
		t, err)
	require.True(t,
		parsed.Valid,
	)
	require.Equal(t,
		"strait:run-token",
		claims.Issuer,
	)
	require.Equal(t, 1, claims.Attempt)
}
