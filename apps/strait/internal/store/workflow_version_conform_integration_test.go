//go:build integration

package store_test

import (
	"path/filepath"
	"testing"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// conformVersion checks a recorded run against specs/workflowversion with the configuration cfg. Every
// integration shard installs the checker.
func conformVersion(t *testing.T, rec *wftrace.Recorder, cfg string) {
	t.Helper()
	dir := filepath.Join("..", "..", "specs", "workflowversion")
	tracelog.Conform(t, rec.Log(), tracelog.Model{
		Spec:   filepath.Join(dir, "WorkflowVersion.tla"),
		Config: filepath.Join(dir, cfg),
	})
}

// conformRelease checks a recorded release against specs/workflowrelease with the configuration cfg.
func conformRelease(t *testing.T, rec *wftrace.Recorder, cfg string) {
	t.Helper()
	dir := filepath.Join("..", "..", "specs", "workflowrelease")
	tracelog.Conform(t, rec.Log(), tracelog.Model{
		Spec:   filepath.Join(dir, "WorkflowRelease.tla"),
		Config: filepath.Join(dir, cfg),
	})
}
