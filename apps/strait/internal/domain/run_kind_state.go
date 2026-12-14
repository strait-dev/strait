package domain

import (
	"maps"
	"slices"
)

// Every run kind uses the states of RunStateName, and a kind has its own move table. The table of
// runMoves is the one of a job. No table lets a run leave a final state, so RunStateName.IsFinal
// holds for every kind.

// codeFirstOnlyMoves are the moves a code-first run (a workflow or an agent) makes and a job does
// not. A person can pause it between two calls, and a resume sends it back to a wait that is still
// open.
var codeFirstOnlyMoves = map[RunStateName][]RunStateName{
	RunStateQueued:  {RunStatePaused},
	RunStateWaiting: {RunStatePaused},
	RunStatePaused:  {RunStateWaiting},
}

var codeFirstRunMoves = joinMoves(runMoves, codeFirstOnlyMoves)

// pipelineRunMoves is the move table of a pipeline run. It is created running, with its steps, and
// stays running while a step waits for a person or an event. No engine claims it, so it is never
// scheduled, queued, waiting, expired or dead_letter.
var pipelineRunMoves = map[RunStateName][]RunStateName{
	RunStateRunning: {
		RunStatePaused, RunStateCompleted, RunStateFailed, RunStateTimedOut, RunStateCanceled,
	},
	// A step that was under way when the run was paused can still end it.
	RunStatePaused: {
		RunStateRunning, RunStateCompleted, RunStateFailed, RunStateTimedOut, RunStateCanceled,
	},
}

// pipelineRunStates are the states of the database function run_rules_hold.
var pipelineRunStates = []RunStateName{
	RunStateRunning, RunStatePaused, RunStateCompleted, RunStateFailed, RunStateTimedOut, RunStateCanceled,
}

func joinMoves(base, more map[RunStateName][]RunStateName) map[RunStateName][]RunStateName {
	out := maps.Clone(base)
	for from, to := range more {
		out[from] = slices.Concat(out[from], to)
	}
	return out
}

// runMovesOf is the move table of a kind. A kind the code does not know has none.
func runMovesOf(kind RunKind) map[RunStateName][]RunStateName {
	switch kind {
	case RunKindJob, RunKindExternal:
		return runMoves
	case RunKindWorkflow, RunKindAgent:
		return codeFirstRunMoves
	case RunKindPipeline:
		return pipelineRunMoves
	default:
		return nil
	}
}

// RunStatesOf returns the states a run of kind can be in.
func RunStatesOf(kind RunKind) []RunStateName {
	switch {
	case !kind.Valid():
		return nil
	case kind == RunKindPipeline:
		return slices.Clone(pipelineRunStates)
	default:
		return RunStates()
	}
}

// NextRunStatesOf returns the states a run of kind may move to from s.
func NextRunStatesOf(kind RunKind, s RunStateName) []RunStateName {
	return slices.Clone(runMovesOf(kind)[s])
}

// CheckRunMoveOf is CheckRunMove for a run of kind.
func CheckRunMoveOf(kind RunKind, from, to RunStateName) error {
	if !kind.Valid() {
		return &UnknownValueError{Subject: runKindSubject}
	}
	if !from.Valid() || !to.Valid() {
		return &UnknownValueError{Subject: runStateSubject}
	}
	if !slices.Contains(runMovesOf(kind)[from], to) {
		return &InvalidTransitionError{Subject: string(kind) + " run", From: string(from), To: string(to)}
	}
	return nil
}

// TransitionRunOf is TransitionRun for a run of kind.
func TransitionRunOf(kind RunKind, from, to RunStateName, reason FailureReason) (RunStateName, error) {
	if err := CheckRunMoveOf(kind, from, to); err != nil {
		return "", err
	}
	if err := CheckRunFailureReason(to, reason); err != nil {
		return "", err
	}
	return to, nil
}

// RunIndexState is the value PostgreSQL computes for runs.index_state. A queued and a running run
// read active, so a claim changes no indexed value. A pipeline run has values of its own, so a
// search by index_state for the runs an engine claims never finds one.
func RunIndexState(kind RunKind, state RunStateName) string {
	switch {
	case kind == RunKindPipeline:
		return "pipeline_" + string(state)
	case state == RunStateQueued || state == RunStateRunning:
		return "active"
	default:
		return string(state)
	}
}
