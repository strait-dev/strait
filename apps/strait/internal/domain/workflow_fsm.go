package domain

import "slices"

var validWorkflowTransitions = map[WorkflowRunStatus][]WorkflowRunStatus{
	WfStatusPending:            {WfStatusRunning, WfStatusCanceled},
	WfStatusRunning:            {WfStatusPaused, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled},
	WfStatusPaused:             {WfStatusRunning, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled},
	WfStatusCompleted:          {},
	WfStatusFailed:             {WfStatusRunning, WfStatusCompensating},
	WfStatusTimedOut:           {WfStatusRunning, WfStatusCompensating},
	WfStatusCanceled:           {},
	WfStatusCompensating:       {WfStatusCompensated, WfStatusCompensationFailed, WfStatusCanceled},
	WfStatusCompensated:        {},
	WfStatusCompensationFailed: {},
}

func ValidateWorkflowTransition(from, to WorkflowRunStatus) error {
	switch from {
	case WfStatusPending:
		if to == WfStatusRunning || to == WfStatusCanceled {
			return nil
		}
	case WfStatusRunning:
		if to == WfStatusPaused || to == WfStatusCompleted || to == WfStatusFailed || to == WfStatusTimedOut || to == WfStatusCanceled {
			return nil
		}
	case WfStatusPaused:
		if to == WfStatusRunning || to == WfStatusCompleted || to == WfStatusFailed || to == WfStatusTimedOut || to == WfStatusCanceled {
			return nil
		}
	case WfStatusCompleted, WfStatusCanceled, WfStatusCompensated, WfStatusCompensationFailed:
	case WfStatusFailed, WfStatusTimedOut:
		if to == WfStatusRunning || to == WfStatusCompensating {
			return nil
		}
	case WfStatusCompensating:
		if to == WfStatusCompensated || to == WfStatusCompensationFailed || to == WfStatusCanceled {
			return nil
		}
	default:
		return &UnknownValueError{Subject: "workflow_run_status"}
	}
	return &InvalidTransitionError{Subject: "workflow run", From: string(from), To: string(to)}
}

var validStepTransitions = map[StepRunStatus][]StepRunStatus{
	StepPending:   {StepWaiting, StepRunning, StepSkipped, StepCanceled, StepCompleted},
	StepWaiting:   {StepRunning, StepSkipped, StepCanceled, StepCompleted, StepFailed},
	StepRunning:   {StepCompleted, StepFailed, StepCanceled},
	StepCompleted: {},
	StepFailed:    {},
	StepSkipped:   {},
	StepCanceled:  {},
}

func ValidateStepTransition(from, to StepRunStatus) error {
	switch from {
	case StepPending:
		if to == StepWaiting || to == StepRunning || to == StepSkipped || to == StepCanceled || to == StepCompleted {
			return nil
		}
	case StepWaiting:
		if to == StepRunning || to == StepSkipped || to == StepCanceled || to == StepCompleted || to == StepFailed {
			return nil
		}
	case StepRunning:
		if to == StepCompleted || to == StepFailed || to == StepCanceled {
			return nil
		}
	case StepCompleted, StepFailed, StepSkipped, StepCanceled:
	default:
		return &UnknownValueError{Subject: "step_run_status"}
	}
	return &InvalidTransitionError{Subject: "step run", From: string(from), To: string(to)}
}

// validStepReopens are the step runs an operator can take back to pending: the retry and replay
// routes reset a step that ended so the engine runs it again. It is not a move of
// validStepTransitions, which keeps every ended step final for the engine's own writes.
var validStepReopens = map[StepRunStatus]struct{}{
	StepCompleted: {},
	StepFailed:    {},
	StepSkipped:   {},
	StepCanceled:  {},
}

// ValidateStepReopen reports whether a step run in status from can be reset to pending by the
// retry and replay routes.
func ValidateStepReopen(from StepRunStatus) error {
	if _, ok := validStepReopens[from]; ok {
		return nil
	}
	if _, ok := validStepTransitions[from]; !ok {
		return &UnknownValueError{Subject: "step_run_status"}
	}
	return &InvalidTransitionError{Subject: "step run reopen", From: string(from), To: string(StepPending)}
}

// ReopensWorkflowRun reports whether the retry and replay routes can take a workflow run in
// status back to running. A failed or timed out run is reopened; a paused or running one already
// has a step to run, and a run that completed, was canceled or compensated is left alone.
func ReopensWorkflowRun(status WorkflowRunStatus) bool {
	return status == WfStatusFailed || status == WfStatusTimedOut
}

// WorkflowRunEnd is how a pipeline run is ended from outside its steps: a cancel,
// a timeout or a recovery policy.
type WorkflowRunEnd struct {
	Status WorkflowRunStatus
	// Error is stored on the run, and Reason on the steps and job runs the end
	// cancels. An empty Reason takes Error.
	Error  string
	Reason string
	// From limits the end to runs in one of these statuses. Empty means any run
	// that has not finished.
	From []WorkflowRunStatus
}

// Applies reports whether a run in status from is one the end ends.
func (e WorkflowRunEnd) Applies(from WorkflowRunStatus) bool {
	if from.IsTerminal() {
		return false
	}
	return len(e.From) == 0 || slices.Contains(e.From, from)
}
