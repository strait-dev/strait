package worker

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// TestBuildDispatchHeaders covers the secret header block and the retry
// headers: keys sliced from one immutable string must match the concatenated
// names, values must equal the revealed secrets, and a duplicate key keeps the
// last secret's value.
func TestBuildDispatchHeaders(t *testing.T) {
	t.Parallel()

	run := &domain.JobRun{Attempt: 1}
	secrets := []domain.JobSecret{
		{SecretKey: "API_KEY", Value: domain.NewSecretValue([]byte("alpha"))},
		{SecretKey: "EMPTY", Value: domain.NewSecretValue(nil)},
		{SecretKey: "ZERO", Value: domain.SecretValue{}},
		{SecretKey: "DUP", Value: domain.NewSecretValue([]byte("first"))},
		{SecretKey: "DUP", Value: domain.NewSecretValue([]byte("second"))},
	}

	headers := buildDispatchHeaders(run, secrets, nil)
	assert.Equal(t, map[string]string{
		"X-Secret-API_KEY": "alpha",
		"X-Secret-EMPTY":   "",
		"X-Secret-ZERO":    "",
		"X-Secret-DUP":     "second",
	}, headers)

	// The sliced keys must remain usable for lookups after the call returns.
	assert.Equal(t, "alpha", headers["X-Secret-API_KEY"])
	assert.Equal(t, "second", headers["X-Secret-DUP"])

	empty := buildDispatchHeaders(run, nil, nil)
	assert.Empty(t, empty)

	createdAt := time.Date(2026, time.December, 15, 10, 30, 0, 0, time.UTC)
	retryRun := &domain.JobRun{Attempt: 2, Error: "upstream timeout"}
	cp := &domain.RunCheckpoint{
		State:     json.RawMessage(`{"step":"charge"}`),
		CreatedAt: createdAt,
	}
	retryHeaders := buildDispatchHeaders(retryRun, secrets, cp)
	assert.Equal(t, "alpha", retryHeaders["X-Secret-API_KEY"])
	assert.JSONEq(t, `{"step":"charge"}`, retryHeaders["X-Last-Checkpoint"])
	assert.Equal(t, createdAt.Format(time.RFC3339), retryHeaders["X-Checkpoint-At"])
	assert.Equal(t, "upstream timeout", retryHeaders["X-Previous-Error"])
	assert.Len(t, retryHeaders, len(secrets)-1+3)

	retryNoCheckpoint := buildDispatchHeaders(&domain.JobRun{Attempt: 2}, secrets, nil)
	assert.Equal(t, "alpha", retryNoCheckpoint["X-Secret-API_KEY"])
	assert.NotContains(t, retryNoCheckpoint, "X-Last-Checkpoint")
	assert.NotContains(t, retryNoCheckpoint, "X-Checkpoint-At")
	assert.NotContains(t, retryNoCheckpoint, "X-Previous-Error")

	firstAttempt := buildDispatchHeaders(&domain.JobRun{Attempt: 1, Error: "ignored"}, secrets, cp)
	assert.NotContains(t, firstAttempt, "X-Last-Checkpoint")
	assert.NotContains(t, firstAttempt, "X-Checkpoint-At")
	assert.NotContains(t, firstAttempt, "X-Previous-Error")
}
