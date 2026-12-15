//go:build integration && longtest

package gwtrace_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/gwtrace"
)

// The names and the values of the recorder are those of specs/gatewayroute: a run sent to a worker, answered
// and applied conforms, and so does one whose worker and engine were lost and the sweep gave it back.
func TestConform_GatewayRouteRecorder(t *testing.T) {
	t.Parallel()
	model := gwtrace.Model(4, 4)

	applied := gwtrace.New()
	require.NoError(t, applied.Record("ClaimRun", nil, gwtrace.Run("running"), gwtrace.Owned(true)))
	require.NoError(t, applied.Record("Route", nil, gwtrace.Waits(1), gwtrace.Routes(1),
		gwtrace.Tasks(gwtrace.Task{Attempt: 1, Gateway: "g1", State: gwtrace.Open})))
	require.NoError(t, applied.See(gwtrace.Tasks(gwtrace.Task{Attempt: 1, Gateway: "g1", State: gwtrace.Result, Delivered: true})))
	require.NoError(t, applied.Record("Apply", nil, gwtrace.Run("completed"), gwtrace.Owned(false), gwtrace.Waits(0),
		gwtrace.Tasks(gwtrace.Task{Attempt: 1, Gateway: "g1", State: gwtrace.Applied, Delivered: true})))
	tracelog.Conform(t, applied.Log(), model)

	lost := gwtrace.New()
	require.NoError(t, lost.Record("ClaimRun", nil, gwtrace.Run("running"), gwtrace.Owned(true)))
	require.NoError(t, lost.See(gwtrace.Waits(1), gwtrace.Routes(1),
		gwtrace.Tasks(gwtrace.Task{Attempt: 1, Gateway: "g1", State: gwtrace.Open, Delivered: true})))
	require.NoError(t, lost.Record("KillEngine", nil, gwtrace.Owned(false), gwtrace.Waits(0)))
	require.NoError(t, lost.Record("Recover", nil, gwtrace.Run("queued"), gwtrace.Attempt(2), gwtrace.Routes(0),
		gwtrace.Tasks(gwtrace.Task{Attempt: 1, Gateway: "g1", State: gwtrace.Lost, Delivered: true, Cancel: true})))
	tracelog.Conform(t, lost.Log(), model)
}
