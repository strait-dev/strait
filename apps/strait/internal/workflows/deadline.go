package workflows

import "time"

// Deadlines of workflow runs (specs/deadline). A run's deadline is an absolute time, fixed when the run is created.
// Every call of the run carries it unchanged in the body and in Strait-Deadline, the call of a retry too, and the
// timeout of a call never passes it (Durations).

// ChildDeadline is the deadline of a child run that a step of a parent with deadline parent creates, with its own run
// timeout own (0 for none), at now: the earlier of the two, or nil when neither sets one (specs/deadline, rule 3). It
// is computed once, when the save creates the child.
func ChildDeadline(parent *time.Time, own time.Duration, now time.Time) *time.Time {
	var deadline *time.Time
	if own > 0 {
		deadline = new(now.Add(own))
	}
	if parent != nil && (deadline == nil || parent.Before(*deadline)) {
		deadline = new(*parent)
	}
	return deadline
}
