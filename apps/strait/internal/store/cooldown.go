package store

import (
	"sync"
	"sync/atomic"
	"time"
)

// cooldownSweepHighWater caps what a Cooldown remembers: past it, the entries
// older than twice the window are dropped.
const cooldownSweepHighWater = 10_000

// Cooldown coalesces writes that repeat on every request, such as when a key was
// last used or who a signed-in person is, into one per id and window. It holds
// for one process. The zero value lets every write through.
type Cooldown struct {
	window   atomic.Int64
	entries  sync.Map // id to cooldownEntry
	size     atomic.Int64
	sweeping atomic.Bool
}

type cooldownEntry struct {
	at    int64
	value string
}

func newCooldown(window time.Duration) *Cooldown {
	c := &Cooldown{}
	c.SetWindow(window)
	return c
}

// SetWindow sets how long a claim holds.
func (c *Cooldown) SetWindow(window time.Duration) {
	c.window.Store(int64(window))
}

// Claim reports whether the caller should write value for id now: it is false
// while the same value was claimed within the window. A caller whose write fails
// calls Forget, so the next one tries again.
func (c *Cooldown) Claim(id, value string) bool {
	window := c.window.Load()
	if window <= 0 {
		return true
	}
	next := cooldownEntry{at: time.Now().UnixNano(), value: value}
	held, loaded := c.entries.LoadOrStore(id, next)
	if !loaded {
		if c.size.Add(1) > cooldownSweepHighWater {
			c.sweep(next.at - 2*window)
		}
		return true
	}
	if entry, ok := held.(cooldownEntry); ok && entry.value == value && next.at-entry.at < window {
		return false
	}
	// Of the callers that find the entry stale at once, one wins the swap.
	return c.entries.CompareAndSwap(id, held, next)
}

// Held reports whether Claim would refuse id with value now. It claims nothing, so of the callers
// that find it free only one goes on to win the claim.
func (c *Cooldown) Held(id, value string) bool {
	held, ok := c.entries.Load(id)
	if !ok {
		return false
	}
	entry, ok := held.(cooldownEntry)
	return ok && entry.value == value && time.Now().UnixNano()-entry.at < c.window.Load()
}

// Forget drops what is remembered for id.
func (c *Cooldown) Forget(id string) {
	if _, loaded := c.entries.LoadAndDelete(id); loaded {
		c.size.Add(-1)
	}
}

// sweep drops the entries claimed before cutoff. One caller sweeps at a time.
func (c *Cooldown) sweep(cutoff int64) {
	if !c.sweeping.CompareAndSwap(false, true) {
		return
	}
	defer c.sweeping.Store(false)

	c.entries.Range(func(id, held any) bool {
		entry, ok := held.(cooldownEntry)
		if ok && entry.at >= cutoff {
			return true
		}
		// An entry claimed again since it was read stays.
		if c.entries.CompareAndDelete(id, held) {
			c.size.Add(-1)
		}
		return true
	})
}
