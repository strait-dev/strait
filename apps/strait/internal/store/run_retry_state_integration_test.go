//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// The declared error belongs to the last error, and the time the retries began to the run.
func TestRunKeepsItsRetryState(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	run, _ := batchRun(t, ctx, q, testutil.ID("project-retry-state"))
	since := time.Now().UTC().Truncate(time.Microsecond)
	declared := &domain.DeclaredError{Type: "not_ready", RetryAfterMs: 5, Data: json.RawMessage(`{"a": 1}`)}

	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{
		"attempt": 2, "error": declared.Error(), "started_at": nil, "retrying_since": since, "declared_error": declared,
	}))
	got, err := q.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.NotNil(t, got.RetryingSince, "RUNS-107")
	assert.True(t, since.Equal(*got.RetryingSince))
	require.NotNil(t, got.DeclaredError, "RUNS-116")
	assert.Equal(t, "not_ready", got.DeclaredError.Type)
	assert.JSONEq(t, `{"a":1}`, string(got.DeclaredError.Data))
	assert.WithinDuration(t, got.Clock.Database, got.DatabaseTime(got.Clock.Process), 0)

	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateDeadLetter, map[string]any{
		"finished_at": time.Now(), "error": "boom", "failure_reason": domain.FailureReasonJobError,
	}))
	got, err = q.GetRun(ctx, run.ID)
	require.NoError(t, err)
	assert.Nil(t, got.DeclaredError, "RUNS-117 an error nobody declared replaces the declared one")
	require.NotNil(t, got.RetryingSince)
	assert.True(t, since.Equal(*got.RetryingSince))
}
