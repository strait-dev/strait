//go:build integration

package store_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/gwtrace"
	"strait/internal/testutil/tracelog/wrtrace"
)

// WFL-224 recorded: each give-back of the disconnect sweep is a Requeue of specs/workerresult, and one that
// spends the attempt is the Recover of specs/gatewayroute, whose sweep always spends it. The last empty call
// leaves a failed task beside a running run for the reaper: the GiveUpLast of specs/workerresult, on a run
// whose first claim is on its last attempt.
func TestConform_LostWorkerWorkflowRun_WFL224(t *testing.T) {
	checkLostWorkflowRuns(t, conformLostWorkflowRun)
}

// conformLostWorkflowRun records what the sweep did to a run whose engine and worker were lost: spent is how many
// attempts it spent, and the task row is the failed one the test read.
func conformLostWorkflowRun(t *testing.T, state string, spent int, delivered, canceled bool) {
	t.Helper()
	result := wrtrace.New()
	require.NoError(t, result.Record("ClaimRun", nil, wrtrace.Run("running"), wrtrace.Task(1, wrtrace.Open),
		wrtrace.TaskAttempt(1, 1), wrtrace.Waits(1)))
	require.NoError(t, result.Record("KillEngine", nil, wrtrace.Waits()))
	if state == string(domain.RunStateRunning) {
		require.Zero(t, spent, "a run left for the reaper keeps its attempt")
		require.NoError(t, result.Record("GiveUpLast", nil, wrtrace.Task(1, wrtrace.GivenUp)))
		tracelog.Conform(t, result.Log(), wrtrace.OnLastAttempt(wrtrace.Model(2, 0)))
		return
	}
	require.NoError(t, result.Record("Requeue", nil, wrtrace.Run(state), wrtrace.Claim(2), wrtrace.Attempt(1+spent),
		wrtrace.Task(1, wrtrace.GivenUp)))
	tracelog.Conform(t, result.Log(), wrtrace.Model(2, 0))
	if spent == 0 {
		return
	}

	route := gwtrace.New()
	open := gwtrace.Task{Attempt: 1, Gateway: "g1", State: gwtrace.Open, Delivered: delivered}
	require.NoError(t, route.Record("ClaimRun", nil, gwtrace.Run("running"), gwtrace.Owned(true)))
	require.NoError(t, route.Record("Route", nil, gwtrace.Waits(1), gwtrace.Routes(1), gwtrace.Tasks(open)))
	require.NoError(t, route.Record("KillEngine", nil, gwtrace.Owned(false), gwtrace.Waits(0)))
	lost := open
	lost.State, lost.Cancel = gwtrace.Lost, canceled
	require.NoError(t, route.Record("Recover", nil, gwtrace.Run(state), gwtrace.Attempt(1+spent), gwtrace.Routes(0),
		gwtrace.Tasks(lost)))
	tracelog.Conform(t, route.Log(), gwtrace.Model(2, 0))
}
