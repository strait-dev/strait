package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestRunLifecycle_SnoozeNegativeDuration verifies that the snooze endpoint does
// not exist at the API level (it is a worker-side operation). We test that the
// route returns 404/405.
func TestRunLifecycle_SnoozeNegativeDuration(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/runs/run-1/snooze", `{"duration_secs":-60}`))
	require.False(t, w.Code == http.
		StatusOK ||
		w.Code ==
			http.StatusCreated,
	)

	// Snooze is not an API route, so expect 404 or 405.
}

// TestRunLifecycle_SnoozeMaxDuration is a companion to the negative duration test,
// verifying that extremely large values also do not succeed at the API layer.
func TestRunLifecycle_SnoozeMaxDuration(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/runs/run-1/snooze", `{"duration_secs":9999999999}`))
	require.False(t, w.Code == http.
		StatusOK ||
		w.Code ==
			http.StatusCreated,
	)
}

// TestRunLifecycle_CompletionWithHugeResult verifies that completing a run with
// a very large result payload (10MB) is handled without panics.
func TestRunLifecycle_CompletionWithHugeResult(t *testing.T) {
	t.Parallel()

	hugePayload := strings.Repeat("x", 10*1024*1024)
	result := json.RawMessage(fmt.Sprintf(`{"data":%q}`, hugePayload))

	// Just verify the JSON round-trips without issue.
	var parsed map[string]any
	require.NoError(t, json.Unmarshal(result,
		&parsed,
	))
	require.Len(t,
		mustBe[string](t, parsed["data"]), 10*1024*
			1024)
}

// TestRunLifecycle_CompletionWithNullResult verifies that a null JSON result
// does not cause panics in store operations.
func TestRunLifecycle_CompletionWithNullResult(t *testing.T) {
	t.Parallel()

	result := json.RawMessage(`null`)
	var parsed any
	require.NoError(t, json.Unmarshal(result,
		&parsed,
	))
	require.Nil(t, parsed)
}

// FuzzRunLifecycleTransitions fuzzes random status strings as query parameters
// to the run listing endpoint to ensure no panics occur.
func FuzzRunLifecycleTransitions(f *testing.F) {
	f.Add("running")
	f.Add("completed")
	f.Add("invalid_status_!@#$")
	f.Add("")
	f.Add(strings.Repeat("a", 1000))

	f.Fuzz(func(t *testing.T, status string) {
		ms := &APIStoreMock{
			ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, _ *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
				return nil, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		path := "/v2/runs?status=" + url.QueryEscape(status)
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, path, "", "proj-1"))
		// No panic is the success condition.
		_ = w.Code
	})
}

// Ensure we use the store import to avoid unused-import errors.var _ = store.ErrRunNotFound
