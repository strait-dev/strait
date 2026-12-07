package ratelimit

import (
	"sync"
	"time"
)

// maxLocalKeys bounds the memory the fallback holds while Redis is away.
const maxLocalKeys = 100_000

// localLimiter counts the same fixed windows as the Redis script, in this
// process.
type localLimiter struct {
	now     func() time.Time
	maxKeys int

	mu      sync.Mutex
	windows map[string]localWindow
}

type localWindow struct {
	count int
	ends  time.Time
}

func newLocalLimiter(now func() time.Time) *localLimiter {
	return &localLimiter{now: now, maxKeys: maxLocalKeys, windows: map[string]localWindow{}}
}

func (l *localLimiter) allow(key string, limit int, window time.Duration) RateLimitResult {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	w, held := l.windows[key]
	if !held {
		l.makeRoomLocked(now)
	}
	if !now.Before(w.ends) {
		w = localWindow{ends: now.Add(window)}
	}
	w.count++
	l.windows[key] = w

	if w.count > limit {
		return RateLimitResult{}
	}
	return RateLimitResult{Allowed: true, Remaining: limit - w.count}
}

// makeRoomLocked keeps the map under its bound: ended windows go first, and a
// full map of live ones gives up a tenth, whose keys start a new window.
func (l *localLimiter) makeRoomLocked(now time.Time) {
	if len(l.windows) < l.maxKeys {
		return
	}
	for key, w := range l.windows {
		if !now.Before(w.ends) {
			delete(l.windows, key)
		}
	}
	keep := l.maxKeys - max(l.maxKeys/10, 1)
	for key := range l.windows {
		if len(l.windows) <= keep {
			return
		}
		delete(l.windows, key)
	}
}
