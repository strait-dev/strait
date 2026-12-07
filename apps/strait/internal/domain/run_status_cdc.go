package domain

// internal/cdc reads run rows by these names until the event outbox replaces
// it, and the cron scheduler still spells canceled the old way. Nothing else may
// use them: this file is deleted with those uses.

// RunStatus is the name internal/cdc uses for a run state.
type RunStatus = RunStateName

// The names those callers and their tests use. Those that are no longer run
// states are never stored.
const (
	StatusQueued     = RunStateQueued
	StatusWaiting    = RunStateWaiting
	StatusCompleted  = RunStateCompleted
	StatusFailed     = RunStateFailed
	StatusTimedOut   = RunStateTimedOut
	StatusCanceled   = RunStateCanceled
	StatusExpired    = RunStateExpired
	StatusDeadLetter = RunStateDeadLetter

	StatusDelayed      RunStatus = "delayed"
	StatusDequeued     RunStatus = "dequeued"
	StatusExecuting    RunStatus = "executing"
	StatusCrashed      RunStatus = "crashed"
	StatusSystemFailed RunStatus = "system_failed"
)

// IsTerminal reports whether the run is in a final state.
func (s RunStateName) IsTerminal() bool { return s.IsFinal() }
