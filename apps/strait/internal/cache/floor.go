package cache

import (
	"sync"
	"time"
)

// maxFloors bounds floorSet. A floor exists only while an L2 barrier write has
// failed, so the set stays small unless Redis is down for long.
const maxFloors = 10_000

// floorSet remembers, per key, a version below which this process refuses an
// L2 entry. It is the process-local stand-in for a barrier that could not be
// written to L2, and each floor ends when the L2 entry it stands for would.
type floorSet[K comparable] struct {
	mu     sync.Mutex
	floors map[K]floor
}

type floor struct {
	version int64
	until   time.Time
}

//nolint:gocognit // eviction and the raise happen under one lock
func (s *floorSet[K]) raise(key K, version int64, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.floors == nil {
		s.floors = make(map[K]floor)
	}
	if len(s.floors) >= maxFloors {
		for k, f := range s.floors {
			if !now.Before(f.until) {
				delete(s.floors, k)
			}
		}
	}
	if len(s.floors) >= maxFloors {
		// Still full of live floors: drop the one that ends first, which is the
		// one whose L2 entry is closest to expiring on its own.
		var victim K
		var victimEnds time.Time
		first := true
		for k, f := range s.floors {
			if first || f.until.Before(victimEnds) {
				victim, victimEnds, first = k, f.until, false
			}
		}
		delete(s.floors, victim)
	}
	if cur, ok := s.floors[key]; ok && cur.version >= version && now.Before(cur.until) {
		return
	}
	s.floors[key] = floor{version: version, until: now.Add(ttl)}
}

func (s *floorSet[K]) get(key K) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.floors[key]
	if !ok {
		return 0
	}
	if !time.Now().Before(f.until) {
		delete(s.floors, key)
		return 0
	}
	return f.version
}
