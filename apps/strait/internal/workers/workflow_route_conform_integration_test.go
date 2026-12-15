//go:build integration && longtest

package workers

import (
	"testing"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/gwtrace"
)

// DISP-008 recorded for specs/gatewayroute. Between the claim and the answer the engine reads lie the Route
// of the engine, the pick, the claim and the send of the gateway, and the answer of the worker.
func TestConform_WorkflowRoute_DISP008(t *testing.T) {
	tracelog.Conform(t, routeWorkflowCall(t).Log(), gwtrace.Model(2, 6))
}
