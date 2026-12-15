package runs

import (
	"errors"
	"fmt"

	"strait/internal/store"
)

var (
	// ErrInvalidTrigger means the trigger can not create a run as asked. Read
	// the reason from *InvalidTriggerError.
	ErrInvalidTrigger = errors.New("invalid trigger")
	// ErrLimitReached means a limit refused the run.
	ErrLimitReached = errors.New("limit reached")
	// ErrDeadLetterFull means the dead-letter cap is full under the reject policy.
	ErrDeadLetterFull = fmt.Errorf("%w: dead letter queue is full", ErrLimitReached)
	// ErrJobNotFound means the job does not exist in the project.
	ErrJobNotFound = store.ErrJobNotFound
	// ErrRunNotFound means the run does not exist in the scope.
	ErrRunNotFound = store.ErrRunNotFound
)

// InvalidReason says why a trigger is invalid.
type InvalidReason string

const (
	ReasonJobDisabled InvalidReason = "job_disabled"
	ReasonJobPaused   InvalidReason = "job_paused"
	// ReasonPayloadTooLarge means the payload is over domain.MaxValueSize.
	ReasonPayloadTooLarge InvalidReason = "payload_too_large"
)

// InvalidTriggerError is an ErrInvalidTrigger with its reason.
type InvalidTriggerError struct {
	Reason InvalidReason
	// Err says more, when there is more to say.
	Err error
}

func (e *InvalidTriggerError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", ErrInvalidTrigger, e.Reason, e.Err)
	}
	return fmt.Sprintf("%s: %s", ErrInvalidTrigger, e.Reason)
}

// Unwrap lets errors.Is find ErrInvalidTrigger, and the cause when there is one.
func (e *InvalidTriggerError) Unwrap() []error {
	if e.Err != nil {
		return []error{ErrInvalidTrigger, e.Err}
	}
	return []error{ErrInvalidTrigger}
}
