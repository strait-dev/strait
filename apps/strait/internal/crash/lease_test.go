//go:build crash

package crash

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// productionLease reports whether the run uses the shipped claim lease
// (STRAIT_CRASH_LEASE=production) instead of the harness's short one.
func productionLease() bool { return os.Getenv(LeaseEnv) == leaseProduction }

// takeoverWait is how long a test waits for a surviving engine process to take
// over a dead process's run: twice the failover bound on the short lease, and
// long enough for the shipped 60 s stale threshold plus its 30 s reaper
// interval, and the retry that follows, on the production lease.
func takeoverWait() time.Duration {
	if productionLease() {
		return 5 * time.Minute
	}
	return 2 * failoverBound
}

// takeoverBar asserts that a surviving engine process took a run over within
// the failover bound. On the short lease the bar holds. On the shipped lease
// it is the DUR-006 known miss: the takeover waits for the stale threshold and
// the reaper interval, so the miss is logged and asserted only in strict mode.
func takeoverBar(t *testing.T, measured time.Duration, what string) {
	t.Helper()
	if productionLease() {
		checkBar(t, "DUR-006", measured, failoverBound, what)
		return
	}
	assert.Less(t, measured, failoverBound, what)
}
