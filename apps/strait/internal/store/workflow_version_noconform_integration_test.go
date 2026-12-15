//go:build integration

package store_test

import (
	"testing"

	"strait/internal/testutil/tracelog/wftrace"
)

// conformVersion records nothing more in the integration shards, which have no checker. The specs job builds
// longtest, whose init replaces it with a check of each recording against specs/workflowversion. A variable and
// not a file under !longtest keeps every file in a lint pass.
var conformVersion = func(*testing.T, *wftrace.Recorder, string) {}
