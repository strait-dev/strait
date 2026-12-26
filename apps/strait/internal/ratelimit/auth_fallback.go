package ratelimit

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// maxAuthFallbackEntries bounds the process-local lockout state. Source
// addresses are attacker-chosen, so the map cannot grow with them.
const maxAuthFallbackEntries = 10_000

// authFallback is the lockout state a replica keeps for itself while Redis
// cannot be reached. Without it a Redis fault would switch the lockout off, and
// a credential-guessing client could time its attempts to the fault. The
// thresholds are the Redis ones, but each replica counts only what it sees, so
// the effective limit during an outage is per replica. When Redis answers again
// the table is merged into it (see mergeableEntries), so a lockout set here holds
// on every replica.
type authFallback struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]*authFallbackEntry
	// size mirrors len(entries) so the common case, an empty table, is read
	// without the lock on every authenticated request.
	size atomic.Int64
	// unsynced is set when an entry changed and cleared when a merge found nothing
	// left to send, so the common case costs no scan.
	unsynced atomic.Bool
	// lastSweep is when expired entries were last dropped, and fullScans counts the walks of the
	// whole table made to make room.
	lastSweep time.Time
	fullScans int
}

type authFallbackEntry struct {
	failures     int
	windowEnds   time.Time
	blockedUntil time.Time
	// version counts changes and synced is the version Redis was last given, so
	// a change that lands while a merge is in flight is not marked as sent.
	version, synced uint64
}

func newAuthFallback() *authFallback {
	return &authFallback{now: time.Now, entries: make(map[string]*authFallbackEntry)}
}

// record counts one failure and returns the count inside the current window.
func (f *authFallback) record(key string, window time.Duration) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	e := f.entries[key]
	if e == nil || !now.Before(e.windowEnds) {
		if e == nil && !f.makeRoomLocked(now) {
			// Every slot holds a live lockout. Count the attempt without
			// growing the table past its bound.
			return 1
		}
		blockedUntil := time.Time{}
		if e != nil {
			blockedUntil = e.blockedUntil
		}
		e = &authFallbackEntry{windowEnds: now.Add(window), blockedUntil: blockedUntil, synced: 0}
		f.entries[key] = e
		f.size.Store(int64(len(f.entries)))
	}
	e.failures++
	e.version++
	f.unsynced.Store(true)
	return e.failures
}

// block records a lockout; a longer one already in place is kept.
func (f *authFallback) block(key string, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e := f.entries[key]
	if e == nil {
		return
	}
	if until := f.now().Add(d); until.After(e.blockedUntil) {
		e.blockedUntil = until
		e.version++
		f.unsynced.Store(true)
	}
}

// blockedFor returns the remaining lockout, or zero.
func (f *authFallback) blockedFor(key string) time.Duration {
	if f.size.Load() == 0 {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e := f.entries[key]
	if e == nil {
		return 0
	}
	if left := e.blockedUntil.Sub(f.now()); left > 0 {
		return left
	}
	return 0
}

// has reports whether a failure is held for the key.
func (f *authFallback) has(key string) bool {
	if f.size.Load() == 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e := f.entries[key]
	return e != nil && f.now().Before(e.windowEnds)
}

func (f *authFallback) clear(keys ...string) {
	if f.size.Load() == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range keys {
		delete(f.entries, k)
	}
	f.size.Store(int64(len(f.entries)))
}

// authFallbackSweepInterval is the least time between two walks of the whole table to drop expired
// entries, and authFallbackEvictSample how many counting entries one eviction looks at.
const (
	authFallbackSweepInterval = time.Second
	authFallbackEvictSample   = 64
)

// makeRoomLocked makes room for one entry when the table is full. It drops expired entries, at
// most once an interval, then, if the table is still full, the counting entry that ends soonest
// among a sample of them. A blocked entry is never evicted for a counting one, so filling the map
// with new addresses cannot lift a lockout. When every entry is a live lockout it reports false
// and the caller does not insert. Source addresses are chosen by the client and the same mutex
// answers every lockout check while Redis is away, so a flood of new addresses must not walk the
// whole table once each.
//
//nolint:cyclop,gocognit,gocyclo // the eviction order that protects lockouts is kept in one place
func (f *authFallback) makeRoomLocked(now time.Time) bool {
	if len(f.entries) < maxAuthFallbackEntries {
		return true
	}
	if now.Sub(f.lastSweep) >= authFallbackSweepInterval {
		f.lastSweep = now
		f.fullScans++
		for k, e := range f.entries {
			if !now.Before(e.windowEnds) && !now.Before(e.blockedUntil) {
				delete(f.entries, k)
			}
		}
	}
	if len(f.entries) >= maxAuthFallbackEntries {
		var victim string
		var victimEnds time.Time
		sampled := 0
		for k, e := range f.entries {
			if now.Before(e.blockedUntil) {
				continue
			}
			if victim == "" || e.windowEnds.Before(victimEnds) {
				victim, victimEnds = k, e.windowEnds
			}
			sampled++
			if sampled >= authFallbackEvictSample {
				break
			}
		}
		if victim != "" {
			delete(f.entries, victim)
		}
	}
	f.size.Store(int64(len(f.entries)))
	return len(f.entries) < maxAuthFallbackEntries
}

// mergeItem is what one entry tells Redis: the failures counted in the window
// that is left, and the lockout that is left.
type mergeItem struct {
	key         string
	failures    int
	windowLeft  time.Duration
	blockedLeft time.Duration
	version     uint64
}

// mergeableEntries returns up to limit entries Redis has not been given, the ones
// with a lockout first: a lockout is what must hold on every replica, a count
// below the threshold only moves the next lockout a little earlier. The table is
// walked in map order, so entries beyond the limit wait for a later merge.
func (f *authFallback) mergeableEntries(limit int) []mergeItem {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	var blocked, counted []mergeItem
	for key, e := range f.entries {
		if e.version == e.synced {
			continue
		}
		item := mergeItem{key: key, failures: e.failures, version: e.version}
		if left := e.windowEnds.Sub(now); left > 0 {
			item.windowLeft = left
		}
		if left := e.blockedUntil.Sub(now); left > 0 {
			item.blockedLeft = left
		}
		switch {
		case item.blockedLeft > 0:
			blocked = append(blocked, item)
		case item.windowLeft > 0:
			counted = append(counted, item)
		default:
			e.synced = e.version
		}
		if len(blocked) >= limit {
			break
		}
	}
	items := slices.Concat(blocked, counted)
	if len(items) > limit {
		items = items[:limit]
	}
	if len(items) == 0 {
		f.unsynced.Store(false)
	}
	return items
}

// markMerged records that Redis was given these entries as they were.
func (f *authFallback) markMerged(items []mergeItem) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, item := range items {
		if e := f.entries[item.key]; e != nil && e.version == item.version {
			e.synced = item.version
		}
	}
}
