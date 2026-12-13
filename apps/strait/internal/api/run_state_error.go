package api

import (
	"fmt"
	"net/http"

	"strait/internal/domain"
)

// Operations an invalid_run_state error names.
const (
	runOperationCancel = "cancel"
	runOperationPause  = "pause"
	runOperationResume = "resume"
	runOperationReplay = "replay"
	// runOperationSendEvent is an event sent to a run's wait.
	runOperationSendEvent = "send_event"
)

// invalidRunState refuses an operation that the run's state does not allow.
func invalidRunState(state domain.RunStateName, operation string) error {
	action := operation
	if operation == runOperationSendEvent {
		action = "send an event to"
	}
	return &typedAPIError{
		status: http.StatusConflict,
		apiError: APIError{
			Code:      ErrorCodeInvalidRunState,
			Message:   fmt.Sprintf("cannot %s a %s run", action, state),
			State:     string(state),
			Operation: operation,
		},
	}
}
