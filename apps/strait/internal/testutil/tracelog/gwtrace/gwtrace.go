// Package gwtrace records what a test saw a run do on the route from an engine to a worker whose stream ends
// in a gateway, in the names of specs/gatewayroute, for everystate conform. It is a wftrace recorder whose
// changes name the variables of that model, so a test writes only what it read from the database.
package gwtrace

import (
	"path/filepath"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// Model is specs/gatewayroute for a test whose package is up directories below apps/strait. hidden is the
// most steps of the model that may happen before a line of the log, such as the claim and the send of a
// gateway, which a test sees only as a delivered row.
func Model(up, hidden int) tracelog.Model {
	parts := make([]string, 0, up+3)
	for range up {
		parts = append(parts, "..")
	}
	parts = append(parts, "specs", "gatewayroute", "GatewayRoute.tla")
	return tracelog.Model{Spec: filepath.Join(parts...), Hidden: hidden}
}

// The states of a task row in the model: assigned or accepted is open, result_received is result,
// completed is applied, and the rest are the ways a row closed.
const (
	Open      = "open"
	Result    = "result"
	Applied   = "applied"
	Declined  = "declined"
	Withdrawn = "withdrawn"
	Lost      = "lost"
	Stopped   = "stopped"
)

// Task is one worker_tasks row of the run.
type Task struct {
	Attempt   int
	Gateway   string
	State     string
	Delivered bool
	Cancel    bool
}

func (t Task) value() map[string]any {
	return map[string]any{"attempt": t.Attempt, "gw": t.Gateway, "st": t.State, "delivered": t.Delivered, "cancel": t.Cancel}
}

// New starts a recorder at the start of the model: a queued run on its first attempt that no engine holds,
// with no task.
func New(start ...wftrace.Change) *wftrace.Recorder {
	return wftrace.New(wftrace.Vars{}, append([]wftrace.Change{
		Run("queued"), Attempt(1), Owned(false), Waits(0), Routes(0), Tasks(),
	}, start...)...)
}

// Run sets runs.state.
func Run(state string) wftrace.Change { return wftrace.Set("run", state) }

// Attempt sets runs.attempt.
func Attempt(n int) wftrace.Change { return wftrace.Set("attempt", n) }

// Owned says whether a live engine holds the claim of the run.
func Owned(owned bool) wftrace.Change { return wftrace.Set("owned", owned) }

// Waits sets the task the engine waits for, by its place among the run's rows from 1, or 0 for none.
func Waits(task int) wftrace.Change { return wftrace.Set("cur", task) }

// Routes sets how many tasks this attempt wrote.
func Routes(n int) wftrace.Change { return wftrace.Set("routes", n) }

// Tasks sets the rows of the run, in the order they were written.
func Tasks(tasks ...Task) wftrace.Change {
	rows := make([]any, len(tasks))
	for i, t := range tasks {
		rows[i] = t.value()
	}
	return wftrace.Set("tasks", rows)
}
