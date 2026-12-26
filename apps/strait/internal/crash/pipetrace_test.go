//go:build crash

package crash

import (
	"testing"

	"strait/internal/testutil/tracelog/pipetrace"
)

// watchPipelines checks, when the test ends, every pipeline run of the stack against specs/pipelinerun (rule 3 of
// the TLA+ gate of P5). The database logs each move with the transaction that makes it, so the recording goes on
// across every kill: a killed process leaves the moves it committed and no other.
func watchPipelines(t *testing.T, s *Stack) {
	t.Helper()
	pipetrace.Watch(t, s.DB)
}
