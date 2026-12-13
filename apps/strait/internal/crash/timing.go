//go:build crash

package crash

import "time"

// maxBodyBytes bounds the request and response bodies the harness reads.
const maxBodyBytes = 1 << 20

// The default waits and pauses of the harness.
const (
	defaultApproveInterval = 200 * time.Millisecond
	defaultLoadTimeout     = 60 * time.Second
	firstTriggerBackoff    = 50 * time.Millisecond
	killPoll               = 20 * time.Millisecond
	lockPoll               = 5 * time.Millisecond
	processReadyWait       = 60 * time.Second
	randomKillMaxGap       = 1500 * time.Millisecond
	readyPoll              = 50 * time.Millisecond
	reconnectPause         = 200 * time.Millisecond
	drainSettle            = 300 * time.Millisecond
	relayReadWait          = 15 * time.Second
	relayStateWait         = 30 * time.Second
	resumeSettle           = 500 * time.Millisecond
	scheduledKillMaxGap    = 800 * time.Millisecond
	stepPoll               = 50 * time.Millisecond
	takeoverLockWait       = 5 * time.Second
)
