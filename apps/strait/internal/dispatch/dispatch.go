// Package dispatch calls customer code. It owns what leaves Strait on a call
// (signing, the run token, the idempotency key, headers), the limits on what
// comes back, and the typed errors that say how a call failed.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
)

// Options travel with one call.
type Options struct {
	// Key is the idempotency key of the run or action. It is required and is the
	// same on every attempt and every target.
	Key     string
	RunID   string
	JobID   string
	Attempt int
	// Claim is the claim generation of the run, written into the run token.
	Claim int64
	// Timeout is the attempt timeout. Zero leaves ctx as the only bound.
	Timeout time.Duration
	// Deadline is the run deadline. It caps Timeout. Zero means none.
	Deadline time.Time
	// Metadata is the run metadata; targets forward its trace context only.
	Metadata map[string]string
	// ResultSchema, when set, rejects an output that does not match it.
	ResultSchema json.RawMessage
}

// Result is what a target answered. It is meaningful next to an error too: the
// fields that describe the exchange stay set.
type Result struct {
	// Output is the value customer code returned. It is empty on any error.
	Output json.RawMessage
	// StatusCode is the HTTP status of the answer, zero when there was none or
	// the target is not HTTP.
	StatusCode int
	// Answered reports that a worker returned a task result.
	Answered bool
	// WorkerTask is the opaque handle of that task result, passed back to the
	// worker plane to close the task.
	WorkerTask any
	// AttemptExpired reports that the attempt time ran out.
	AttemptExpired bool
	// NotSent reports that the call was refused before anything was sent: it
	// could not be built, the SSRF guard blocked the target, or no worker was
	// there to take it. Call sets it.
	NotSent bool
}

// Target is one place customer code runs.
type Target interface {
	// Send delivers payload once and returns the answer. Implementations return
	// the typed errors of this package and honor ctx.
	Send(ctx context.Context, payload []byte, opts Options) (Result, error)
}

// Call makes one attempt at target. It refuses a call without an idempotency
// key, bounds it by the attempt timeout and the run deadline, and rejects an
// output the result schema does not accept.
func Call(ctx context.Context, target Target, payload []byte, opts Options) (Result, error) {
	if opts.Key == "" {
		return Result{NotSent: true}, &SetupError{Permanent: true, Err: ErrMissingKey}
	}

	attemptCtx, cancel := attemptContext(ctx, opts)
	defer cancel()

	result, err := target.Send(attemptCtx, payload, opts)
	result.AttemptExpired = errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
	result.NotSent = refusedBeforeSend(err)
	if err != nil {
		result.Output = nil
		if result.AttemptExpired && !errors.Is(err, ErrCallTimedOut) {
			err = fmt.Errorf("%w: %w", ErrCallTimedOut, err)
		}
		return result, err
	}

	if len(opts.ResultSchema) > 0 && len(result.Output) > 0 {
		if schemaErr := domain.ValidateJSONSchema(result.Output, opts.ResultSchema); schemaErr != nil {
			result.Output = nil
			return result, fmt.Errorf("%w: %w", ErrBadResult, schemaErr)
		}
	}
	return result, nil
}

// Fallback makes the second call of an attempt after the primary target failed
// with primaryErr. It carries the same payload and options, so the same key,
// and gets its own attempt time under the run deadline. ctx must not be the
// context the primary call already spent.
func Fallback(ctx context.Context, target Target, payload []byte, opts Options, primaryErr error) (Result, error) {
	result, err := Call(ctx, target, payload, opts)
	if err == nil {
		return result, nil
	}
	return result, errors.Join(
		fmt.Errorf("primary dispatch failed: %w", primaryErr),
		fmt.Errorf("fallback dispatch failed: %w", err),
	)
}

// refusedBeforeSend reports an error of Target.Send that says nothing was sent.
func refusedBeforeSend(err error) bool {
	var setupErr *SetupError
	return errors.As(err, &setupErr) || errors.Is(err, ErrTargetBlocked) || errors.Is(err, ErrNoWorkerAvailable)
}

func attemptContext(ctx context.Context, opts Options) (context.Context, context.CancelFunc) {
	deadline := opts.Deadline
	if opts.Timeout > 0 {
		if attemptEnd := time.Now().Add(opts.Timeout); deadline.IsZero() || attemptEnd.Before(deadline) {
			deadline = attemptEnd
		}
	}
	if deadline.IsZero() {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, deadline)
}
