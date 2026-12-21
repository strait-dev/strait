//go:build crash

package crash

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/testutil/stack"
)

// productionLease reports whether the run uses the shipped claim lease
// (STRAIT_CRASH_LEASE=production) instead of the harness's short one.
func productionLease() bool { return os.Getenv(LeaseEnv) == stack.LeaseProduction }

// takeoverWait is how long a test waits for a surviving engine process to take
// over a dead process's run: twice the failover bound on the short lease, and
// long enough for the shipped 20 s stale threshold plus its 5 s stale scan,
// and the retry that follows, on the production lease.
func takeoverWait() time.Duration {
	if productionLease() {
		return 5 * time.Minute
	}
	return 2 * failoverBound
}

// takeoverBar asserts that a surviving engine process took a run over within
// the failover bound (DUR-006), on the short lease and on the shipped one.
func takeoverBar(t *testing.T, measured time.Duration, what string) {
	t.Helper()
	if productionLease() {
		checkBar(t, "DUR-006", measured, failoverBound, what)
		return
	}
	assert.Less(t, measured, failoverBound, what)
}

// recoveryBound is how long every run may take to finish after the last kill.
// On the short lease it covers the stale threshold, the reaper interval, and
// the stale retry backoff of a run that lost several attempts in a row; on the
// shipped lease the stale threshold and stale scan alone take up to 25 s per
// lost attempt, so the bound grows.
var recoveryBound = func() time.Duration {
	if productionLease() {
		return 12 * time.Minute
	}
	return 3 * time.Minute
}()

// testTimeout is a test's context timeout d, extended on the shipped lease,
// where every takeover waits for the stale threshold and the stale scan.
func testTimeout(d time.Duration) time.Duration {
	if productionLease() {
		return d + 15*time.Minute
	}
	return d
}
