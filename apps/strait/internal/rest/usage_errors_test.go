package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/usage"
)

type usageErrorBody struct {
	Error struct {
		Code    string     `json:"code"`
		Message string     `json:"message"`
		Kind    string     `json:"kind"`
		Limit   *int64     `json:"limit"`
		Current *int64     `json:"current"`
		ResetAt *time.Time `json:"reset_at"`
	} `json:"error"`
}

func writeUsageError(t *testing.T, err error) (*httptest.ResponseRecorder, usageErrorBody) {
	t.Helper()
	mapped := usageAPIError(err)
	require.Error(t, mapped)
	w := httptest.NewRecorder()
	writeTypedError(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/trigger", nil), mapped)
	var body usageErrorBody
	require.NoError(t, json.NewDecoder(w.Body).Decode(&body))
	return w, body
}

func TestUsageAPIError(t *testing.T) {
	t.Parallel()

	t.Run("REST-088 a limit refusal is 429 with the limit body and Retry-After", func(t *testing.T) {
		t.Parallel()
		reset := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)
		over := &usage.OverLimitError{
			ProjectID: "p1", Kind: "runs_per_month", Meter: usage.MeterRuns,
			Limit: 100, Used: 100, ResetAt: reset,
		}
		w, body := writeUsageError(t, fmt.Errorf("enqueue: %w", over))

		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Equal(t, "limit_exceeded", body.Error.Code)
		assert.Equal(t, "runs_per_month", body.Error.Kind)
		require.NotNil(t, body.Error.Limit)
		assert.Equal(t, int64(100), *body.Error.Limit)
		require.NotNil(t, body.Error.Current)
		assert.Equal(t, int64(100), *body.Error.Current)
		require.NotNil(t, body.Error.ResetAt)
		assert.True(t, body.Error.ResetAt.Equal(reset))

		retry, convErr := strconv.Atoi(w.Header().Get("Retry-After"))
		require.NoError(t, convErr)
		assert.Positive(t, retry)
		assert.LessOrEqual(t, retry, 2*3600)
	})

	t.Run("REST-088 a counted resource has no reset time and no Retry-After", func(t *testing.T) {
		t.Parallel()
		over := &usage.OverLimitError{ProjectID: "p1", Kind: "jobs", Limit: 5, Used: 5}
		w, body := writeUsageError(t, over)

		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Equal(t, "jobs", body.Error.Kind)
		assert.Nil(t, body.Error.ResetAt)
		assert.Empty(t, w.Header().Get("Retry-After"))
	})

	t.Run("REST-089 a usage store outage is 503 and hides the cause", func(t *testing.T) {
		t.Parallel()
		degraded := &usage.DegradedError{Op: "lock", Err: errors.New("dial tcp 10.0.0.7:5432: refused")}
		w, body := writeUsageError(t, fmt.Errorf("enqueue: %w", degraded))

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Equal(t, "service_degraded", body.Error.Code)
		assert.NotEmpty(t, w.Header().Get("Retry-After"))
		assert.NotContains(t, w.Body.String(), "10.0.0.7")
	})

	t.Run("an unrelated error is not mapped", func(t *testing.T) {
		t.Parallel()
		assert.NoError(t, usageAPIError(errors.New("boom")))
		assert.NoError(t, usageAPIError(nil))
	})
}
