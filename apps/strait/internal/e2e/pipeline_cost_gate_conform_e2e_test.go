//go:build integration && longtest

package e2e_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/testutil/tracelog"
)

var costGateModel = tracelog.Model{Spec: "../../specs/cost-gate/CostGate.tla"}

// TestConform_CostGateFromTheAPI holds a cost gate that a caller set over the API
// to the model of one gated step: asked once when the run starts, and its job run
// once, only after the approval.
func TestConform_CostGateFromTheAPI(t *testing.T) {
	// ready is the state of the step before its run starts, which the model starts from.
	ready := tracelog.State{"step": "ready", "approval": "none", "asks": 0, "jobs": 0, "owed": false, "blocked": false}
	run := func(t *testing.T, l *tracelog.Log, action string, do func() string) string {
		t.Helper()
		var runID string
		require.NoError(t, l.Do(action, func() (tracelog.State, error) {
			runID = do()
			return gateState(t, runID), nil
		}))
		return runID
	}

	for _, tc := range []struct {
		name, verdict, reason, end string
	}{
		{name: "PIPE-080 approved", verdict: "approve", reason: approvals.ReasonAsRequested, end: "Approve"},
		{name: "PIPE-080 rejected", verdict: "reject", reason: approvals.ReasonTooRisky, end: "Reject"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var l tracelog.Log
			rig := newCostGateRig(t)
			pipelineID := asString(t, wfCreatePipeline(t, rig.srv, rig.projectID, "Gate", "cost-gate-"+newID(),
				[]map[string]any{rig.gate("")}), "id")
			l.See(ready)
			runID := run(t, &l, "Start", func() string { return rig.trigger(t, pipelineID) })
			rig.fireTimers(t)
			l.See(gateState(t, runID))
			run(t, &l, tc.end, func() string {
				rig.answer(t, runID, tc.verdict, tc.reason)
				return runID
			})
			tracelog.Conform(t, &l, costGateModel)
		})
	}
}
