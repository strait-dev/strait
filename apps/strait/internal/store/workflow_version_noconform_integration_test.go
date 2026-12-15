//go:build integration && !longtest

package store_test

import (
	"testing"

	"strait/internal/testutil/tracelog/wftrace"
)

// conformVersion records nothing more in the integration shards, which have no checker: the specs job builds
// longtest and checks each recording against specs/workflowversion.
func conformVersion(*testing.T, *wftrace.Recorder, string) {}
