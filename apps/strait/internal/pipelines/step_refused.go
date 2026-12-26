package pipelines

import (
	"errors"
	"fmt"

	storepkg "strait/internal/store"
)

// StepRefusedError is the error of an approve, skip or force-complete that the
// state of the step or of its approval does not allow. Its message says why and
// is safe to show to the caller. Every other error of those calls is a failure.
type StepRefusedError struct {
	Reason string
}

func (e *StepRefusedError) Error() string { return e.Reason }

func refuseStep(format string, args ...any) error {
	return &StepRefusedError{Reason: fmt.Sprintf(format, args...)}
}

// stepMovedError refuses a step another writer moved first.
func stepMovedError(stepRef string, err error) error {
	if errors.Is(err, storepkg.ErrRunConflict) || errors.Is(err, storepkg.ErrStepRunStatusConflict) {
		return refuseStep("step %s was changed by another request", stepRef)
	}
	return err
}
