//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkAuditAppendPerHandoff is the cost the worker plane stopped paying for each task it
// handed to a worker: one append to the project's audit chain. Every append of a project locks
// the head of one chain, so appends from many streams of a project queue behind each other. The
// parallel case is the dispatch rate one project can reach when each handoff appends.
func BenchmarkAuditAppendPerHandoff(b *testing.B) {
	ctx := context.Background()
	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	q := store.New(pool)
	key, err := store.DeriveAuditSigningKey("audit-append-bench")
	require.NoError(b, err)
	q.SetAuditSigningKey(key)

	require.NoError(b, testDB.CleanTables(ctx))
	project := testutil.ID("project-audit-append-bench")
	newEvent := func() *domain.AuditEvent {
		return &domain.AuditEvent{
			ProjectID:    project,
			ActorID:      "worker",
			ActorType:    "system",
			Action:       domain.AuditActionJobCreated,
			ResourceType: "run",
			ResourceID:   testutil.ID("run-audit-append-bench"),
			Details:      json.RawMessage(`{"worker_id":"w","task_id":"t","attempt":1}`),
		}
	}

	b.Run("one_stream", func(b *testing.B) {
		counter.Reset()
		b.ReportAllocs()
		for b.Loop() {
			require.NoError(b, q.AppendAuditEvents(ctx, newEvent()))
		}
		counter.Report(b, b.N)
	})

	b.Run("parallel_streams", func(b *testing.B) {
		counter.Reset()
		b.ReportAllocs()
		b.SetParallelism(8)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := q.AppendAuditEvents(ctx, newEvent()); err != nil {
					b.Error(err)
					return
				}
			}
		})
		counter.Report(b, b.N)
	})
}
