//go:build integration

package store_test

import (
	"testing"

	"strait/internal/testutil/tracelog/pipetrace"
)

// watchPipelines checks, when the test ends, every pipeline run made after this call (rule 3 of the TLA+ gate
// of P5). A test of the store writes the rows of a run in the states it needs, so each run is checked from the
// state its first transaction left, against the tables of specs/common.
func watchPipelines(t *testing.T) {
	t.Helper()
	pipetrace.WatchMoves(t, testDB.Pool)
}
