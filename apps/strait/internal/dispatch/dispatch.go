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

	"strait/internal/dispatch/workertask"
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
	// Deadline is when the attempt ends, on the clock of the database that also holds the run
	// timeout. It is never after the run timeout. The zero time sends none.
	Deadline time.Time
	// Metadata is the run metadata; targets forward its trace context only.
	Metadata map[string]string
	// ResultSchema, when set, rejects an output that does not match it. The caller checks an
	// OutputRef, whose value Call never reads.
	ResultSchema json.RawMessage
	// PayloadRef, when set, is sent in place of the payload. The customer reads the value with the
	// run token.
	PayloadRef *domain.ValueRef
	// Resume is what earlier attempts left, for a worker. An HTTP call has it in its headers already.
	Resume *domain.CallResume
}

// Result is what a target answered. It is meaningful next to an error too: the
// fields that describe the exchange stay set.
type Result struct {
	// Output is the value customer code returned. It is empty on any error.
	Output json.RawMessage
	// OutputRef is set in place of Output when customer code answered with a reference to a value it
	// uploaded. Nothing about it is checked but its shape.
	OutputRef *domain.ValueRef
	// StatusCode is the HTTP status of the answer, zero when there was none or
	// the target is not HTTP.
	StatusCode int
	// WorkerTask is what a worker answered. It is nil when no worker did.
	WorkerTask *workertask.Result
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
// key and one whose time is already up, both before anything is sent, and rejects an output the result schema does not accept. The caller bounds
// the attempt with ctx: Call adds no timeout of its own.
func Call(ctx context.Context, target Target, payload []byte, opts Options) (Result, error) {
	if opts.Key == "" {
		return Result{NotSent: true}, &SetupError{Permanent: true, Err: ErrMissingKey}
	}

	if err := ctx.Err(); errors.Is(err, context.DeadlineExceeded) {
		return Result{NotSent: true, AttemptExpired: true}, &SetupError{Err: fmt.Errorf("%w: %w", ErrCallTimedOut, err)}
	}

	result, err := target.Send(ctx, payload, opts)
	result.AttemptExpired = errors.Is(ctx.Err(), context.DeadlineExceeded)
	result.NotSent = refusedBeforeSend(err)
	if err != nil {
		result.Output, result.OutputRef = nil, nil
		if result.AttemptExpired && !errors.Is(err, ErrCallTimedOut) {
			err = fmt.Errorf("%w: %w", ErrCallTimedOut, err)
		}
		return result, err
	}

	if err := CheckResult(result.Output, opts.ResultSchema); err != nil {
		result.Output = nil
		return result, err
	}
	return result, nil
}

// CheckResult returns ErrBadResult for an output that schema rejects. An empty
// schema or output passes.
func CheckResult(output, schema json.RawMessage) error {
	if len(schema) == 0 || len(output) == 0 {
		return nil
	}
	if err := domain.ValidateJSONSchema(output, schema); err != nil {
		return fmt.Errorf("%w: %w", ErrBadResult, err)
	}
	return nil
}

// Fallback makes the second call of an attempt after the primary target failed
// with primaryErr. It carries the same payload and options, so the same key.
// ctx must not be the context the primary call already spent: the fallback has
// an attempt time of its own.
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
	return errors.As(err, &setupErr) || errors.Is(err, ErrTargetBlocked) || errors.Is(err, ErrNoWorkerAvailable) ||
		errors.Is(err, ErrCallNotSent)
}
