//go:build integration

package wftrace_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// workflowCall is the model of the calls of a workflow run. Its journal holds,
// for each of the three steps, 0 or the claim whose result is saved.
var workflowCall = tracelog.Model{
	Spec: filepath.Join("..", "..", "..", "..", "specs", "workflowcall", "WorkflowCall.tla"),
	// A call replays the saved steps and runs the next one before it saves:
	// steps of the client that a test of the server does not see.
	Hidden: 3,
}

func start(r func(...wftrace.Change) error) error {
	return r(wftrace.Run("queued"), wftrace.Set("claim", 0), wftrace.Set("open", false),
		wftrace.Step("1", 0), wftrace.Step("2", 0), wftrace.Step("3", 0), wftrace.Set("wait", "none"))
}

// TestConform_WorkflowRecorder checks the lines of the recorder against the model
// itself. The recorded runs are the ones protocol.md shows: the code of the
// workflow tickets records the same moves from the rows it reads.
func TestConform_WorkflowRecorder(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-214 SPECS-033 a run with a step, a wait and a second call is a run of the model", func(t *testing.T) {
		t.Parallel()
		r := wftrace.New(wftrace.Vars{})
		require.NoError(t, start(r.See))
		steps := []struct {
			action  string
			params  []any
			changes []wftrace.Change
		}{
			{"Claim", nil, []wftrace.Change{wftrace.Run("running"), wftrace.Set("claim", 1), wftrace.Set("open", true)}},
			{"Save", []any{1}, []wftrace.Change{wftrace.Step("1", 1)}},
			{"OpenWait", []any{1}, []wftrace.Change{wftrace.Set("wait", "open")}},
			{"Suspend", []any{1}, []wftrace.Change{wftrace.Run("waiting"), wftrace.Set("open", false)}},
			// The model writes the row of an event as the claim after the last one.
			{"Event", nil, []wftrace.Change{wftrace.Set("wait", "resolved"), wftrace.Step("2", 6), wftrace.Run("queued")}},
			{"Claim", nil, []wftrace.Change{wftrace.Run("running"), wftrace.Set("claim", 2), wftrace.Set("open", true)}},
			{"Save", []any{2}, []wftrace.Change{wftrace.Step("3", 2)}},
			{"Complete", []any{2}, []wftrace.Change{wftrace.Run("completed"), wftrace.Set("open", false)}},
		}
		for _, s := range steps {
			require.NoError(t, r.Record(s.action, s.params, s.changes...))
		}
		tracelog.Conform(t, r.Log(), workflowCall)
	})

	t.Run("TOOL-214 SPECS-033 a save after a cancel is not a run of the model", func(t *testing.T) {
		t.Parallel()
		r := wftrace.New(wftrace.Vars{})
		require.NoError(t, start(r.See))
		require.NoError(t, r.Record("Claim", nil, wftrace.Run("running"), wftrace.Set("claim", 1), wftrace.Set("open", true)))
		require.NoError(t, r.Record("Cancel", nil, wftrace.Run("canceled")))
		require.NoError(t, r.Record("Save", []any{1}, wftrace.Step("1", 1)))
		o := &failure{TB: t}
		tracelog.Conform(o, r.Log(), workflowCall)
		assert.Contains(t, o.said, tracelog.ErrNotAllowed.Error())
	})
}

// failure keeps the failure Conform reports instead of failing the test.
type failure struct {
	testing.TB

	said string
}

func (f *failure) Errorf(_ string, args ...any) {
	for _, arg := range args {
		if err, ok := arg.(error); ok {
			f.said = err.Error()
		}
	}
}
