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
	// ErrMixedBatch means the runs of one IntakeRequest are not all of one project and job. Read
	// which run differs from *MixedBatchError.
	ErrMixedBatch = errors.New("runs of more than one job in one request")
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

// MixedBatchError is an ErrMixedBatch with the first run that is not of the job of the first one.
type MixedBatchError struct {
	Index int
}

func (e *MixedBatchError) Error() string {
	return fmt.Sprintf("%s: run %d", ErrMixedBatch, e.Index)
}

// Unwrap lets errors.Is find ErrMixedBatch.
func (e *MixedBatchError) Unwrap() error { return ErrMixedBatch }
