package workers

import (
	"context"
	"errors"
	"fmt"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

// errNoRunTokenKey refuses an assignment that could not carry a run token.
var errNoRunTokenKey = errors.New("no run token signing key")

type idempotencyKeyContextKey struct{}

// WithIdempotencyKey carries the idempotency key of a call to WorkerDispatch,
// which puts it on the TaskAssignment.
func WithIdempotencyKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, idempotencyKeyContextKey{}, key)
}

// IdempotencyKeyFromContext returns the key WithIdempotencyKey put on ctx.
func IdempotencyKeyFromContext(ctx context.Context) (string, bool) {
	key, ok := ctx.Value(idempotencyKeyContextKey{}).(string)
	return key, ok && key != ""
}

// assignmentIdempotencyKey returns the caller's key, or the key of the run. The
// derivation is deterministic, so both are the same on every attempt.
func assignmentIdempotencyKey(ctx context.Context, run *domain.JobRun) (string, error) {
	if key, ok := IdempotencyKeyFromContext(ctx); ok {
		return key, nil
	}
	key, err := straitcrypto.IdempotencyKey(straitcrypto.IdempotencySubject{ProjectID: run.ProjectID, RunID: run.ID})
	if err != nil {
		return "", fmt.Errorf("derive idempotency key: %w", err)
	}
	return key, nil
}
