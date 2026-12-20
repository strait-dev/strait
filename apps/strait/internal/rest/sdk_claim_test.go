package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestRunClaimSuperseded(t *testing.T) {
	t.Parallel()
	const attempt, claim = 2, int64(7)

	for name, tc := range map[string]struct {
		state      domain.RunStateName
		attempt    int
		generation int64
		want       bool
	}{
		"the claim that is running":                   {state: domain.RunStateRunning, attempt: 2, generation: 7},
		"a holder that put its run into waiting":      {state: domain.RunStateWaiting, attempt: 2, generation: 8},
		"a holder whose run was paused":               {state: domain.RunStatePaused, attempt: 2, generation: 8},
		"a run handed back to the queue":              {state: domain.RunStateQueued, attempt: 2, generation: 8, want: true},
		"a run claimed again on the same attempt":     {state: domain.RunStateRunning, attempt: 2, generation: 8, want: true},
		"a later claim that is now waiting":           {state: domain.RunStateWaiting, attempt: 2, generation: 9, want: true},
		"a run paused again after it was handed back": {state: domain.RunStatePaused, attempt: 2, generation: 9, want: true},
		"a run on a later attempt":                    {state: domain.RunStateRunning, attempt: 3, generation: 7, want: true},
		"a generation the run has not reached":        {state: domain.RunStateRunning, attempt: 2, generation: 6, want: true},
		"a waiting run that was never released by it": {state: domain.RunStateWaiting, attempt: 2, generation: 7, want: true},
	} {
		t.Run("ACC-089 "+name, func(t *testing.T) {
			t.Parallel()
			run := store.RunTokenState{State: tc.state, Attempt: tc.attempt, ClaimGeneration: tc.generation}
			assert.Equal(t, tc.want, runClaimSuperseded(run, attempt, claim))
		})
	}
}

// claimStore is an API store whose one run carries the given claim generation.
type claimStore struct {
	*APIStoreMock

	state      domain.RunStateName
	generation int64
}

func (s claimStore) GetRunTokenState(context.Context, string) (store.RunTokenState, error) {
	return store.RunTokenState{State: s.state, Attempt: 1, ClaimGeneration: s.generation, ProjectID: "proj-1"}, nil
}

func TestSDKCallsFromASupersededClaim(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T, state domain.RunStateName, generation int64) (*Server, *APIStoreMock) {
		t.Helper()
		ms := &APIStoreMock{}
		return newTestServer(t, claimStore{APIStoreMock: ms, state: state, generation: generation}, &mockQueue{}, nil), ms
	}

	t.Run("ACC-089 every call from a superseded claim is 409 and writes nothing", func(t *testing.T) {
		t.Parallel()
		srv, ms := newServer(t, domain.RunStateRunning, testTokenClaim+1)
		token := secRunTokenMint(t, srv.config.JWTSigningKey, secRunTokenClaims(1))
		routes := secRunTokenRoutes(t, srv)
		require.NotEmpty(t, routes)

		for _, rt := range routes {
			r := httptest.NewRequestWithContext(t.Context(), rt.Method, secRunTokenPath(rt.Route), nil)
			r.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			assert.Equal(t, http.StatusConflict, w.Code, "%s %s: %s", rt.Method, rt.Route, w.Body.String())
		}
		assert.Empty(t, ms.UpdateRunStatusScopedCalls())
		assert.Empty(t, ms.GetRunCalls())
	})

	t.Run("ACC-085 a token with no claim is refused", func(t *testing.T) {
		t.Parallel()
		srv, _ := newServer(t, domain.RunStateRunning, testTokenClaim)
		claims := secRunTokenClaims(1)
		claims.Claim = 0
		claims.Subject = "run-1"
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/heartbeat", nil)
		r.Header.Set("Authorization", "Bearer "+secRunTokenMint(t, srv.config.JWTSigningKey, claims))
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
	})
}
