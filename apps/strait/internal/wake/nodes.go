package wake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"sync"
	"time"
)

// NodeChannel is the channel on which one process is told that another left work for it. role says
// what the process does. The id is hashed, so a channel name is never longer than PostgreSQL
// allows, whatever an operator names a process.
func NodeChannel(role, id string) string {
	sum := sha256.Sum256([]byte(id))
	return "strait_" + role + "_" + hex.EncodeToString(sum[:16])
}

// Nodes wakes single processes, where a Waker wakes every process that does one kind of work. The
// caller asks for a wake once its transaction has committed. One notification is under way at a
// time and carries every channel asked for since the last one, so it costs an idle node no wait
// and a busy one far fewer transactions than wakes. It is a hint like any other: who listens also
// polls.
type Nodes struct {
	logger *slog.Logger

	mu      sync.Mutex
	owed    map[string]struct{}
	pending chan struct{}
}

// NewNodes returns a Nodes. It sends nothing until Run is called.
func NewNodes(logger *slog.Logger) *Nodes {
	if logger == nil {
		logger = slog.Default()
	}
	return &Nodes{logger: logger, owed: map[string]struct{}{}, pending: make(chan struct{}, 1)}
}

// Wake asks for a notification on channel. It never blocks.
func (n *Nodes) Wake(channel string) {
	n.mu.Lock()
	n.owed[channel] = struct{}{}
	n.mu.Unlock()
	select {
	case n.pending <- struct{}{}:
	default:
	}
}

// Run sends what is asked for until ctx ends, then sends what is left. A notification that fails is
// dropped after one line for the outage: its listener finds the work at its next poll, and a wake
// sent later than that is worth nothing.
func (n *Nodes) Run(ctx context.Context, db Execer) {
	failing := false
	for {
		select {
		case <-ctx.Done():
			n.pass(ctx, db, failing)
			return
		case <-n.pending:
			failing = n.pass(ctx, db, failing)
		}
		if !failing {
			continue
		}
		pause := time.NewTimer(firstRetry)
		select {
		case <-ctx.Done():
		case <-pause.C:
		}
		pause.Stop()
	}
}

// pass is one send that outlives its panic, which counts as a failed one: without another, no wake
// would be sent until the process ends. It is telemetry.RunRecovered, which this package cannot
// import: telemetry imports store, and store this package.
func (n *Nodes) pass(ctx context.Context, db Execer, failing bool) (nowFailing bool) {
	defer func() {
		if r := recover(); r != nil {
			nowFailing = true
			n.logger.Error("background task panicked", "task", "wake of another process", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	return n.send(ctx, db, failing)
}

// send notifies the channels owed and reports whether sending is failing.
func (n *Nodes) send(ctx context.Context, db Execer, failing bool) bool {
	n.mu.Lock()
	channels := slices.Collect(maps.Keys(n.owed))
	clear(n.owed)
	n.mu.Unlock()
	if len(channels) == 0 {
		return failing
	}
	// Shutdown must not cut off a notification that is on its way.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	defer cancel()
	if _, err := db.Exec(ctx, notifySQL, channels); err != nil {
		recordFailure(ctx)
		if !failing {
			n.logger.Warn("wake notification to another process failed, it finds its work by polling", "error", err)
		}
		return true
	}
	return false
}
