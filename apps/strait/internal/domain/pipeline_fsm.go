package domain

import "slices"

const pipelineRunStatusSubject = "pipeline_run_status"

// validPipelineTransitions maps each pipeline run status to the statuses it may move to. A final
// run never moves: a retry or a replay is a new run linked to it, and its undo is UndoState.
var validPipelineTransitions = map[PipelineRunStatus][]PipelineRunStatus{
	WfStatusRunning:   {WfStatusPaused, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled},
	WfStatusPaused:    {WfStatusRunning, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled},
	WfStatusCompleted: {},
	WfStatusFailed:    {},
	WfStatusTimedOut:  {},
	WfStatusCanceled:  {},
}

func ValidatePipelineTransition(from, to PipelineRunStatus) error {
	allowed, known := validPipelineTransitions[from]
	if !known {
		return &UnknownValueError{Subject: pipelineRunStatusSubject}
	}
	if slices.Contains(allowed, to) {
		return nil
	}
	return &InvalidTransitionError{Subject: "pipeline run", From: string(from), To: string(to)}
}

// validStepTransitions is validPipelineTransitions for a step run.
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
	allowed, known := validStepTransitions[from]
	if !known {
		return &UnknownValueError{Subject: "step_run_status"}
	}
	if slices.Contains(allowed, to) {
		return nil
	}
	return &InvalidTransitionError{Subject: "step run", From: string(from), To: string(to)}
}

// PipelineRunEnd is how a pipeline run is ended from outside its steps: a cancel,
// a timeout or a recovery policy.
type PipelineRunEnd struct {
	Status PipelineRunStatus
	// Error is stored on the run, and Reason on the steps and job runs the end
	// cancels. An empty Reason takes Error.
	Error  string
	Reason string
	// FailureReason says why a run that ends failed did. Empty is system_error: nothing the run did
	// ended it.
	FailureReason FailureReason
	// From limits the end to runs in one of these statuses. Empty means any run
	// that has not finished.
	From []PipelineRunStatus
}

// Applies reports whether a run in status from is one the end ends.
func (e PipelineRunEnd) Applies(from PipelineRunStatus) bool {
	if from.IsTerminal() {
		return false
	}
	return len(e.From) == 0 || slices.Contains(e.From, from)
}
