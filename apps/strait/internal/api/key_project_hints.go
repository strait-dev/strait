package api

import "sync"

// keyProjectHints remembers, for this process only, which project each API key
// belongs to. A key's project never changes, so a hint is not stale; it can only
// be absent, or wrong if a key hash were reused for another key. It is a guess
// that lets the request read the quota of the project it expects in the same
// round trip as the key, and nothing is decided from it: the project of a
// request always comes from the key row, and a guess that differs is dropped
// (see authPrefetch.settle).
type keyProjectHints struct {
	mu      sync.RWMutex
	limit   int
	project map[string]string
}

func newKeyProjectHints(limit int) *keyProjectHints {
	return &keyProjectHints{limit: limit, project: make(map[string]string, min(limit, 1024))}
}

func (h *keyProjectHints) get(keyHash string) (string, bool) {
	if h == nil {
		return "", false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	project, ok := h.project[keyHash]
	return project, ok
}

// set records the project of a key that authenticated. A full table drops an
// arbitrary entry, which only costs that key its next speculative read.
func (h *keyProjectHints) set(keyHash, projectID string) {
	if h == nil || keyHash == "" || projectID == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.project[keyHash]; !ok && len(h.project) >= h.limit {
		for victim := range h.project {
			delete(h.project, victim)
			break
		}
	}
	h.project[keyHash] = projectID
}

func (h *keyProjectHints) forget(keyHash string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	delete(h.project, keyHash)
	h.mu.Unlock()
}

func (h *keyProjectHints) len() int {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.project)
}
