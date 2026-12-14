package store

import (
	"sync"
	"time"
)

// LeaderSight is what this process has seen of the holder of one leader lock.
type LeaderSight struct {
	// HeldAt is when some process, this one or another, was last seen to hold the
	// lock: now while this process holds it, and the first time it asked when it
	// never saw a holder.
	HeldAt time.Time
	// Taken counts the times this process took the lock and was not the holder it
	// last knew of: the first time, after another process held it, and after it lost
	// its session.
	Taken int64
}

// leaderWatch remembers the leader locks this process asks for. Every session that
// takes one reports to it: RunWithAdvisoryLock, OutboxListener and TimerSession.
type leaderWatch struct {
	mu    sync.Mutex
	locks map[int64]*leaderSight
}

type leaderSight struct {
	heldAt time.Time
	taken  int64
	// holding is set while this process holds the lock, and last once it was the
	// last holder it knows of.
	holding, last bool
}

// leaders is the process's view, as its metrics are: the sessions that take leader
// locks belong to different objects.
//
//nolint:gochecknoglobals // one view for each process
var leaders leaderWatch

// LeaderLockSight returns what this process has seen of lockID's holder, and false
// when it never asked for the lock.
func LeaderLockSight(lockID int64) (LeaderSight, bool) { return leaders.sight(lockID) }

func (w *leaderWatch) sight(lockID int64) (LeaderSight, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	lock, ok := w.locks[lockID]
	if !ok {
		return LeaderSight{}, false
	}
	seen := LeaderSight{HeldAt: lock.heldAt, Taken: lock.taken}
	if lock.holding {
		seen.HeldAt = time.Now()
	}
	return seen, true
}

// asks records that this process is about to ask for the lock, so that a lock it can
// never ask for, because the database refuses its sessions, shows as one without a
// holder.
func (w *leaderWatch) asks(lockID int64) {
	w.update(lockID, func(*leaderSight) {})
}

// answered records the answer: either this process holds the lock now or another does.
func (w *leaderWatch) answered(lockID int64, acquired bool) {
	w.update(lockID, func(lock *leaderSight) {
		lock.heldAt = time.Now()
		if acquired && !lock.last {
			lock.taken++
		}
		lock.holding, lock.last = acquired, acquired
	})
}

// gaveUp records that this process no longer holds the lock. A holder that lost its
// session does not know who held the lock since.
func (w *leaderWatch) gaveUp(lockID int64, lost bool) {
	w.update(lockID, func(lock *leaderSight) {
		if !lock.holding {
			return
		}
		lock.heldAt = time.Now()
		lock.holding, lock.last = false, !lost
	})
}

func (w *leaderWatch) update(lockID int64, change func(*leaderSight)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.locks == nil {
		w.locks = make(map[int64]*leaderSight)
	}
	lock, ok := w.locks[lockID]
	if !ok {
		lock = &leaderSight{heldAt: time.Now()}
		w.locks[lockID] = lock
	}
	change(lock)
}
