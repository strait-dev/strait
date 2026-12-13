//go:build integration

package testutil

import "strait/internal/store"

// AccessProjectScope is the scope a test writes a project's rows under. It
// panics on an empty id, which is a broken test setup.
func AccessProjectScope(projectID string) store.ProjectScope {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		panic(err)
	}
	return scope
}
