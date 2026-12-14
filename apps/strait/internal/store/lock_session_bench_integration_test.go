//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// BenchmarkRunWithAdvisoryLock measures what a leader pass costs around its work: the lock
// session, the watcher beside the work and the unlock.
func BenchmarkRunWithAdvisoryLock(b *testing.B) {
	queries := store.New(testDB.Pool)
	b.ReportAllocs()
	for b.Loop() {
		acquired, err := queries.RunWithAdvisoryLock(b.Context(), lockSessionTestID+50, func(context.Context) error { return nil })
		require.NoError(b, err)
		require.True(b, acquired)
	}
}
