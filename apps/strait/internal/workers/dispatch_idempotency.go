package workers

import (
	"context"
	"errors"
	"fmt"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

// errNoRunTokenKey refuses an assignment that could not carry a run token.
var errNoRunTokenKey = errors.New("no run token signing key")

type idempotencyKeyContextKey struct{}

type callDeadlineContextKey struct{}

type callResumeContextKey struct{}

// WithCall carries the idempotency key and the deadline of a call to WorkerDispatch, which puts
// them on the TaskAssignment. deadline is on the clock of the database; the zero time sends none.
func WithCall(ctx context.Context, key string, deadline time.Time) context.Context {
	return context.WithValue(WithIdempotencyKey(ctx, key), callDeadlineContextKey{}, deadline)
}

// CallDeadlineFromContext returns the deadline WithCall put on ctx, or the zero time.
func CallDeadlineFromContext(ctx context.Context) time.Time {
	deadline, _ := ctx.Value(callDeadlineContextKey{}).(time.Time)
	return deadline
}

// WithResume carries what earlier attempts left for a call to WorkerDispatch, which puts it on the TaskAssignment.
func WithResume(ctx context.Context, resume *domain.CallResume) context.Context {
	if resume == nil {
		return ctx
	}
	return context.WithValue(ctx, callResumeContextKey{}, resume)
}

// ResumeFromContext returns what WithResume put on ctx, or nil.
func ResumeFromContext(ctx context.Context) *domain.CallResume {
	resume, _ := ctx.Value(callResumeContextKey{}).(*domain.CallResume)
	return resume
}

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
