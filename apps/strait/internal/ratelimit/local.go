package ratelimit

import (
	"sync"
	"sync/atomic"
	"time"
)

// maxLocalKeys bounds the memory the fallback holds while Redis is away.
const maxLocalKeys = 100_000

// localLimiter counts the same fixed windows as the Redis script, in this
// process.
type localLimiter struct {
	now     func() time.Time
	maxKeys int
	// until is the end of the last window that was opened, in Unix nanoseconds. No window is live after it, so
	// a request that Redis answers takes no lock here unless Redis was away a moment ago.
	until atomic.Int64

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
		makeRoom(l.windows, l.maxKeys, func(w localWindow) bool { return !now.Before(w.ends) })
	}
	if !now.Before(w.ends) {
		w = localWindow{ends: now.Add(window)}
		l.until.Store(max(l.until.Load(), w.ends.UnixNano()))
	}
	return l.countLocked(key, w, limit)
}

// allowLive counts the request in the window of key that this process opened while Redis was away. live is
// false when there is none, and nothing is counted then.
func (l *localLimiter) allowLive(key string, limit int) (result RateLimitResult, live bool) {
	now := l.now()
	if now.UnixNano() >= l.until.Load() {
		return RateLimitResult{}, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	w, held := l.windows[key]
	if !held || !now.Before(w.ends) {
		delete(l.windows, key)
		return RateLimitResult{}, false
	}
	return l.countLocked(key, w, limit), true
}

func (l *localLimiter) countLocked(key string, w localWindow, limit int) RateLimitResult {
	w.count++
	l.windows[key] = w
	if w.count > limit {
		return RateLimitResult{}
	}
	return RateLimitResult{Allowed: true, Remaining: limit - w.count}
}

// makeRoom keeps a map of windows under its bound before a key is added: ended
// windows go first, and a full map of live ones gives up a tenth, whose keys
// start again.
func makeRoom[V any](windows map[string]V, maxKeys int, ended func(V) bool) {
	if len(windows) < maxKeys {
		return
	}
	for key, w := range windows {
		if ended(w) {
			delete(windows, key)
		}
	}
	keep := maxKeys - max(maxKeys/10, 1)
	for key := range windows {
		if len(windows) <= keep {
			return
		}
		delete(windows, key)
	}
}
