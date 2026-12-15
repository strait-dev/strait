package workflows

import (
	"strings"

	"strait/internal/domain"
)

// The typed error a parent gets from a child that failed. This file holds only what the invoke of
// internal/workflows/wait_timers.go needs of agent H's lifecycle.go (branch v2-p5-wf-lifecycle), copied as it is
// there; the join keeps H's file.

// ErrTypeChildFailed is the error of an invoke whose child ended without a result and without a typed error.
const ErrTypeChildFailed = "strait.child_failed"

// ChildStepError is the error the invoke step of a parent saves when its child ended without a result. A child that
// failed with a typed error gives it to the parent with its type, message and data, so the parent's code catches it
// by type; it is not tried again, because the child has used its own tries. Any other end is strait.child_failed,
// with the state of the child as its reason.
func ChildStepError(state domain.RunStateName, declared *domain.DeclaredError, message string) *StepError {
	noRetry := false
	if declared != nil && declared.Type != "" && !strings.HasPrefix(declared.Type, "strait.") {
		return &StepError{
			Type: declared.Type, Message: declared.Message, Data: declared.Data, Retry: &noRetry,
			Reason: string(state),
		}
	}
	if message == "" {
		message = "the child run ended " + string(state)
	}
	return &StepError{Type: ErrTypeChildFailed, Message: message, Retry: &noRetry, Reason: string(state)}
}
