//go:build integration && longtest

package wrtrace_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wrtrace"
)

// The names and the values of the recorder are those of specs/workerresult: a run whose engine died is given
// back on the same attempt or the next, and an answer recorded under the claim that holds the run moves it.
// Move is named by a mover record the model keeps apart, so a line sees its effect and does not name it.
func TestConform_WorkerResultRecorder(t *testing.T) {
	t.Parallel()
	model := wrtrace.Model(4, 2)

	for _, attempt := range []int{1, 2} {
		r := wrtrace.New()
		require.NoError(t, r.Record("ClaimRun", nil, wrtrace.Run("running"), wrtrace.Task(1, wrtrace.Open),
			wrtrace.TaskAttempt(1, 1), wrtrace.Waits(1)))
		require.NoError(t, r.Record("KillEngine", nil, wrtrace.Waits()))
		require.NoError(t, r.Record("Requeue", nil, wrtrace.Run("queued"), wrtrace.Claim(2), wrtrace.Attempt(attempt),
			wrtrace.Task(1, wrtrace.GivenUp)))
		tracelog.Conform(t, r.Log(), model)
	}

	late := wrtrace.New()
	require.NoError(t, late.Record("ClaimRun", nil, wrtrace.Run("running"), wrtrace.Task(1, wrtrace.Open),
		wrtrace.TaskAttempt(1, 1), wrtrace.Waits(1)))
	require.NoError(t, late.Record("KillEngine", nil, wrtrace.Waits()))
	require.NoError(t, late.See(wrtrace.Task(1, wrtrace.Recorded)))
	require.NoError(t, late.See(wrtrace.Run("completed"), wrtrace.Task(1, wrtrace.Closed), wrtrace.Applied(1, 1)))
	tracelog.Conform(t, late.Log(), model)
}
