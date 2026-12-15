//go:build integration && longtest

package store_test

import (
	"path/filepath"
	"testing"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// conformVersion checks a recorded run against specs/workflowversion with the configuration cfg. It runs in the
// specs job, which installs the checker.
func conformVersion(t *testing.T, rec *wftrace.Recorder, cfg string) {
	t.Helper()
	dir := filepath.Join("..", "..", "specs", "workflowversion")
	tracelog.Conform(t, rec.Log(), tracelog.Model{
		Spec:   filepath.Join(dir, "WorkflowVersion.tla"),
		Config: filepath.Join(dir, cfg),
	})
}
