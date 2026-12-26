package rest

import (
	"sync"

	"strait/internal/store"
)

// writeScopes collects the project of each scoped write a handler makes.
type writeScopes struct {
	mu       sync.Mutex
	projects []string
}

func (w *writeScopes) add(scope store.TenantScope) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.projects = append(w.projects, scope.ProjectID())
}

func (w *writeScopes) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.projects...)
}
