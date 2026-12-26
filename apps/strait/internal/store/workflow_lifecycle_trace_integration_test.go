//go:build integration

package store_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// The tests of pause, resume, cancel, deadlines and cleanups record what the rows of each run showed, in the names
// of the models in specs/, and everystate conform checks each recording against its model. A test records a step
// after it committed, and the rows it read after the step.
//
// The names of a model and the rows differ in a few places, each named here once:
//   - workflowcall: a running run with a pause request is "paused" while its call is open, as Row of the model says.
//     The first step of the model is a step of type run, its wait a step of type sleep.
//   - deadline: a step.sleep stands where the model waits for a child, which the recording leaves out.
//   - workflowcleanup: an end by the outcome of the last call (completed or failed) is "completed", an end from
//     outside (cancel or timeout) is "canceled". open is the last call of the run: it is over when the call ends,
//     though the end from outside closed its attempt already, because the cleanup run waits for the call.
var (
	workflowCallModel = tracelog.Model{
		Spec: filepath.Join("..", "..", "specs", "workflowcall", "WorkflowCall.tla"),
		// The client runs a step before it saves it, and replays the saved ones: steps the server does not see.
		Hidden: 3,
	}
	deadlineModel = tracelog.Model{
		Spec: filepath.Join("..", "..", "specs", "deadline", "Deadline.tla"),
		// The clock of the model ticks up to the deadline, and a sweep reads the run before its move.
		Hidden: 5,
	}
	workflowCleanupModel = tracelog.Model{
		Spec: filepath.Join("..", "..", "specs", "workflowcleanup", "WorkflowCleanup.tla"),
		// The cleanup call begins a cleanup before it saves it, and steps of branches commit in an unknown order.
		Hidden: 3,
	}
)

// wfTrace is the recording of one run for one model.
type wfTrace struct {
	t     *testing.T
	r     *wftrace.Recorder
	model tracelog.Model
}

func newWFTrace(t *testing.T, model tracelog.Model, start ...wftrace.Change) *wfTrace {
	t.Helper()
	return &wfTrace{t: t, r: wftrace.New(wftrace.Vars{}, start...), model: model}
}

// callTrace starts a recording of a queued workflow run for workflowcall.
func callTrace(t *testing.T) *wfTrace {
	t.Helper()
	return newWFTrace(t, workflowCallModel, wftrace.Run("queued"), wftrace.Set("claim", 0), wftrace.Set("open", false),
		wftrace.Step("1", 0), wftrace.Step("2", 0), wftrace.Step("3", 0), wftrace.Set("wait", "none"))
}

// deadlineTrace starts a recording of a queued workflow run for deadline. With child, it records the child too.
func deadlineTrace(t *testing.T, child bool) *wfTrace {
	t.Helper()
	start := []wftrace.Change{wftrace.Run("queued"), wftrace.Set("open", false), wftrace.Set("saves", 0)}
	if child {
		start = append(start, wftrace.Set("child", "none"))
	}
	return newWFTrace(t, deadlineModel, start...)
}

// cleanupTrace starts a recording of a running workflow run on its first call for workflowcleanup.
func cleanupTrace(t *testing.T) *wfTrace {
	t.Helper()
	return newWFTrace(t, workflowCleanupModel, wftrace.Run("running"), wftrace.Set("open", true),
		wftrace.Set("reg", []any{}), wftrace.Set("clean", "none"), wftrace.Set("over", []any{}))
}

// do records one step of the code with the action of the model.
func (w *wfTrace) do(action string, params []any, changes ...wftrace.Change) {
	w.t.Helper()
	require.NoError(w.t, w.r.Record(action, params, changes...))
}

// see records the rows after a call that must change nothing, or after steps whose order the test does not know.
func (w *wfTrace) see(changes ...wftrace.Change) {
	w.t.Helper()
	require.NoError(w.t, w.r.See(changes...))
}

// conform fails the test when the model does not allow the recorded run.
func (w *wfTrace) conform() {
	w.t.Helper()
	tracelog.Conform(w.t, w.r.Log(), w.model)
}

// claimed is the move of a claim in workflowcall.
func claimed(claim int) []wftrace.Change {
	return []wftrace.Change{wftrace.Run("running"), wftrace.Set("claim", claim), wftrace.Set("open", true)}
}
