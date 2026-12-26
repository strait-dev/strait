package rest

import (
	"maps"
	"slices"
	"sync"
	"time"
)

// permissionProjectKeys are the entries this process stored, by project. A key
// that was not stored again for twice the lifetime of an entry is dropped: no
// cache holds its entry.
type permissionProjectKeys struct {
	entryTTL time.Duration

	mu        sync.Mutex
	stored    map[string]map[string]time.Time
	nextSweep time.Time
}

func (k *permissionProjectKeys) add(projectID, key string) {
	now := time.Now()
	k.mu.Lock()
	defer k.mu.Unlock()
	if !now.Before(k.nextSweep) {
		k.sweep(now)
	}
	if k.stored == nil {
		k.stored = make(map[string]map[string]time.Time)
	}
	keys := k.stored[projectID]
	if keys == nil {
		keys = make(map[string]time.Time)
		k.stored[projectID] = keys
	}
	keys[key] = now
}

// sweep drops the keys of entries that have expired. The next one comes after as
// long again, so the cost of a sweep is shared by the stores of that time.
func (k *permissionProjectKeys) sweep(now time.Time) {
	idle := 2 * k.entryTTL
	for projectID, keys := range k.stored {
		maps.DeleteFunc(keys, func(_ string, stored time.Time) bool { return now.Sub(stored) >= idle })
		if len(keys) == 0 {
			delete(k.stored, projectID)
		}
	}
	k.nextSweep = now.Add(idle)
}

// drop removes key and reports whether the project had one.
func (k *permissionProjectKeys) drop(projectID, key string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	keys := k.stored[projectID]
	if keys == nil {
		return false
	}
	delete(keys, key)
	if len(keys) == 0 {
		delete(k.stored, projectID)
	}
	return true
}

func (k *permissionProjectKeys) clear(projectID string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.stored, projectID)
}

func (k *permissionProjectKeys) of(projectID string) []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Collect(maps.Keys(k.stored[projectID]))
}
