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

// workflowTransitions maps each workflow run status to the statuses it may move
// to. A status with none is final; a status absent from the table is unknown.
var workflowTransitions = map[WorkflowRunStatus][]WorkflowRunStatus{
	WfStatusPending:            {WfStatusRunning, WfStatusCanceled},
	WfStatusRunning:            {WfStatusPaused, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled},
	WfStatusPaused:             {WfStatusRunning, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled},
	WfStatusCompleted:          {},
	WfStatusCanceled:           {},
	WfStatusCompensated:        {},
	WfStatusCompensationFailed: {},
	WfStatusFailed:             {WfStatusRunning, WfStatusCompensating},
	WfStatusTimedOut:           {WfStatusRunning, WfStatusCompensating},
	WfStatusCompensating:       {WfStatusCompensated, WfStatusCompensationFailed, WfStatusCanceled},
}

// stepTransitions is workflowTransitions for a step run.
var stepTransitions = map[StepRunStatus][]StepRunStatus{
	StepPending:   {StepWaiting, StepRunning, StepSkipped, StepCanceled, StepCompleted},
	StepWaiting:   {StepRunning, StepSkipped, StepCanceled, StepCompleted, StepFailed},
	StepRunning:   {StepCompleted, StepFailed, StepCanceled},
	StepCompleted: {},
	StepFailed:    {},
	StepSkipped:   {},
	StepCanceled:  {},
}

func ValidateWorkflowTransition(from, to WorkflowRunStatus) error {
	allowed, known := workflowTransitions[from]
	if !known {
		return &UnknownValueError{Subject: "workflow_run_status"}
	}
	if slices.Contains(allowed, to) {
		return nil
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
	allowed, known := stepTransitions[from]
	if !known {
		return &UnknownValueError{Subject: "step_run_status"}
	}
	if slices.Contains(allowed, to) {
		return nil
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
