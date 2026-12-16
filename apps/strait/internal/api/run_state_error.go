package api

import (
	"context"
	"fmt"
	"net/http"

	"strait/internal/domain"
	"strait/internal/store"
)

// Operations an invalid_run_state error names.
const (
	runOperationCancel = "cancel"
	runOperationPause  = "pause"
	runOperationResume = "resume"
	runOperationReplay = "replay"
	// runOperationRestart and runOperationReschedule have no workflow route: a workflow run is not restarted or
	// rescheduled.
	runOperationRestart    = "restart"
	runOperationReschedule = "reschedule"
)

// invalidRunState refuses an operation that the run's state does not allow.
func invalidRunState(state domain.RunStateName, operation string) error {
	return &typedAPIError{
		status: http.StatusConflict,
		apiError: APIError{
			Code:      ErrorCodeInvalidRunState,
			Message:   fmt.Sprintf("cannot %s a %s run", operation, state),
			State:     string(state),
			Operation: operation,
		},
	}
}

// workflowRunKinds reads whether a run is a code-first workflow run.
type workflowRunKinds interface {
	IsWorkflowRun(ctx context.Context, scope store.TenantScope, runID string) (bool, error)
}

// workflowRunRoutes names, by operation, the route that does it to a workflow run.
var workflowRunRoutes = map[string]string{
	runOperationPause:  "POST /v1" + workflowRunControlPath + "/pause",
	runOperationResume: "POST /v1" + workflowRunControlPath + "/resume",
	runOperationCancel: "POST /v1" + workflowRunControlPath + "/cancel",
	runOperationReplay: "POST " + workflowReplayPath,
}

// refuseWorkflowRun refuses an operation of a generic run route on a code-first workflow run, and names the route
// that does it. The generic moves know nothing of the call that holds a workflow run: a pause there would end the
// claim before the step in flight is saved, and a replay would make a job run of a workflow.
func (s *Server) refuseWorkflowRun(ctx context.Context, run *domain.JobRun, operation string) error {
	kinds, ok := s.store.(workflowRunKinds)
	if !ok {
		return nil
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return err
	}
	workflow, err := kinds.IsWorkflowRun(ctx, scope, run.ID)
	if err != nil {
		return lookupError(err, store.ErrRunNotFound, "run not found", "failed to get run")
	}
	if !workflow {
		return nil
	}
	route, ok := workflowRunRoutes[operation]
	if !ok {
		return &typedAPIError{
			status:   http.StatusConflict,
			apiError: APIError{Code: ErrorCodeConflict, Message: fmt.Sprintf("cannot %s a workflow run", operation)},
		}
	}
	return &typedAPIError{
		status: http.StatusConflict,
		apiError: APIError{
			Code:    ErrorCodeConflict,
			Message: fmt.Sprintf("cannot %s a workflow run here: use %s", operation, route),
			Details: []string{route},
		},
	}
}
