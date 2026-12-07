//go:build integration

package record_test

import (
	"context"
	"strconv"
	"testing"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// BenchmarkAppend appends to one chain what a caller that holds that many entries
// appends. lock-rt/op and lock-ms/op are what happens while the chain's head is
// locked.
func BenchmarkAppend(b *testing.B) {
	for _, size := range []int{1, 50, 500} {
		b.Run("entries="+strconv.Itoa(size), func(b *testing.B) {
			ctx := context.Background()
			require.NoError(b, recordDB.CleanTables(ctx))
			counter := &testutil.RoundTrips{LockStatement: "FOR UPDATE OF h"}
			pool, err := recordDB.TracedPool(ctx, counter)
			require.NoError(b, err)
			b.Cleanup(pool.Close)

			queries := store.New(pool)
			queries.SetSecretEncryptionKey("record-test-encryption-key-000000")
			key, err := store.DeriveAuditSigningKey("record-test-secret")
			require.NoError(b, err)
			queries.SetAuditSigningKey(key)
			project := testutil.ID("record-bench")

			// The first append creates the head and the signing key.
			require.NoError(b, appendBatch(ctx, queries, project, benchEntries(1)))
			counter.Reset()
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				entries := benchEntries(size)
				b.StartTimer()
				require.NoError(b, appendBatch(ctx, queries, project, entries))
			}
			counter.Report(b, b.N)
			b.ReportMetric(float64(counter.Count())/float64(b.N*size), "rt/entry")
		})
	}
}

func benchEntries(n int) []*domain.AuditEvent {
	entries := make([]*domain.AuditEvent, n)
	for i := range entries {
		entries[i] = newEntry(i)
	}
	return entries
}

func appendBatch(ctx context.Context, queries *store.Queries, project string, entries []*domain.AuditEvent) error {
	scope, err := store.NewProjectScope(project)
	if err != nil {
		return err
	}
	log := record.New(queries)
	for _, entry := range entries {
		if err := log.Append(ctx, scope, entry); err != nil {
			return err
		}
	}
	return nil
}
