package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Idempotency-Key is the header, and X-Idempotency-Key its older name, which counts only without it.
func TestTriggerIdempotencyKey_RUNS030_REST044(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ name, key, older, want string }{
		{"both", "key", "older", "key"},
		{"only the older name", "", "older", "older"},
		{"only the key", "key", "", "key"},
		{"none", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := triggerIdempotencyKey(&TriggerJobInput{IdempotencyKey: tc.key, XIdempotencyKey: tc.older})
			require.NoError(t, err)
			require.Equal(t, tc.want, got)

			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/job-1/trigger", nil)
			r.Header.Set("Idempotency-Key", tc.key)
			r.Header.Set("X-Idempotency-Key", tc.older)
			require.Equal(t, tc.want, idempotencyKeyFrom(r), "the saved answers and the large triggers use the same key")
		})
	}
}

func TestTriggerIdempotencyKeyRejectsTooLong(t *testing.T) {
	t.Parallel()

	_, err := triggerIdempotencyKey(&TriggerJobInput{
		XIdempotencyKey: strings.Repeat("x", maxIdempotencyKeyLength+1),
	})
	require.Error(t, err)
	require.Contains(
		t, err.
			Error(), "idempotency key must be 256 characters or fewer")
}

func TestTriggerIdempotencyHitReturnsExistingRun(t *testing.T) {
	t.Parallel()

	srv := &Server{store: &APIStoreMock{
		GetRunByIdempotencyKeyFunc: func(_ context.Context, jobID, key string) (*domain.JobRun, error) {
			require.Equal(t, "job-1",
				jobID)
			require.Equal(t, "idem-key",
				key)

			return &domain.JobRun{ID: "run-existing", Status: domain.RunStateQueued}, nil
		},
	}}

	hit, err := srv.triggerIdempotencyHit(context.Background(), &domain.Job{ID: "job-1"}, "idem-key")
	require.NoError(t, err)

	assertIdempotencyResponse(t, hit, "run-existing", domain.RunStateQueued)
}

func assertIdempotencyResponse(t *testing.T, err *rawStatusError, runID string, status domain.RunStateName) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, http.StatusOK,
		err.
			status)

	body, ok := err.body.(triggerIdempotencyResponse)
	require.True(
		t, ok)
	require.Equal(t, runID,
		body.ID)
	require.Equal(t, status,
		body.Status)
	require.True(t, body.IdempotencyHit)
}
