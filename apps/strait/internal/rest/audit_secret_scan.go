package rest

import "strait/internal/store"

// scanAndRedact replaces secret-shaped values in decoded details and returns the
// names of the shapes found. The Record applies the same scan when it stores an
// entry; this one runs earlier so queued and dead-lettered payloads are clean.
func scanAndRedact(value any) (redacted any, matches []string) {
	return store.RedactSecretShapes(value)
}
