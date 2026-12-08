//go:build !integration

package telemetry

import (
	"testing"

	"strait/internal/testutil/leakcheck"

	"go.uber.org/goleak"
)

// TestMain fails the package when a goroutine it started outlives its tests.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, leakcheck.Options(
		// Tests of the Init functions start the Sentry batch processors and the
		// Pyroscope session and do not call their shutdown; the process-wide
		// clients keep their goroutines until exit.
		goleak.IgnoreAnyFunction("github.com/getsentry/sentry-go.(*batchProcessor[...]).run"),
		goleak.IgnoreAnyFunction("github.com/grafana/pyroscope-go/upstream/remote.(*Remote).handleJobs"),
		goleak.IgnoreAnyFunction("github.com/grafana/pyroscope-go.(*Session).takeSnapshots"),
		goleak.IgnoreAnyFunction("github.com/grafana/pyroscope-go.(*cpuProfileCollector).Start"),
		goleak.IgnoreAnyFunction("runtime/pprof.profileWriter"),
	)...)
}
