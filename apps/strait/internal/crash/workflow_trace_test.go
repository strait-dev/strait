//go:build crash

package crash

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
)

// The recording of WatchWorkflows must refuse a run that breaks a promise of specs/workflowcall, or a crash test
// that conforms proves nothing. These are the moves the log would hold for such runs.
func TestWorkflowRecordingIsChecked(t *testing.T) {
	t.Parallel()
	run := func(state string, claim int64) workflowMove { return workflowMove{state: state, claim: claim} }
	step := func(name, state string, claim int64) workflowMove {
		return workflowMove{step: "/" + name + "/0", state: state, claim: claim}
	}
	tx := func(id string, moves ...workflowMove) []workflowMove {
		for i := range moves {
			moves[i].tx = id
		}
		return moves
	}
	created := workflowMove{tx: "0", state: "queued", claim: 0, created: true}
	cases := []struct {
		name    string
		moves   []workflowMove
		allowed bool
	}{
		{
			name: "DUR-107 a run killed after its first save and completed by the next claim conforms",
			moves: append([]workflowMove{created}, append(append(append(append(append(append(
				tx("1", run("running", 1)), tx("2", step("a", "completed", 1))...), tx("3", run("queued", 1))...),
				tx("4", run("running", 2))...), tx("5", step("b", "completed", 2))...), tx("6", step("c", "completed", 2))...),
				tx("7", run("completed", 2))...)...),
			allowed: true,
		},
		{
			name: "DUR-107 a step saved by a claim that lost the run is refused (NoStaleSave)",
			moves: append([]workflowMove{created}, append(append(append(append(
				tx("1", run("running", 1)), tx("2", run("queued", 1))...), tx("3", run("running", 2))...),
				tx("4", step("a", "completed", 1))...), tx("5", step("b", "completed", 2))...)...),
		},
		{
			name: "DUR-107 a run completed with a step missing is refused (CompleteIsWhole)",
			moves: append([]workflowMove{created}, append(append(append(
				tx("1", run("running", 1)), tx("2", step("a", "completed", 1))...), tx("3", step("b", "completed", 1))...),
				tx("4", run("completed", 1))...)...),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			rec, model, err := workflowRecording(dir, workflowSteps, tc.moves)
			require.NoError(t, err)
			err = tracelog.Check(context.Background(), dir, rec.Log(), model)
			if errorsIsNoChecker(err) {
				t.Skip(err)
			}
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, tracelog.ErrNotAllowed)
		})
	}
}

func errorsIsNoChecker(err error) bool { return errors.Is(err, tracelog.ErrNoChecker) }
