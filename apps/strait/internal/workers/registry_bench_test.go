package workers

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkReserveWorker reserves and releases a slot on a node with 10,000
// workers spread over 100 projects, which is the lookup every dispatch makes.
func BenchmarkReserveWorker(b *testing.B) {
	registry := NewConnectionRegistry()
	for i := range 10_000 {
		require.NoError(b, registry.Register(makeWorker(
			fmt.Sprintf("worker-%d", i),
			fmt.Sprintf("project-%d", i%100),
			fmt.Sprintf("key-%d", i%100),
			[]string{"default"}, 4,
		)))
	}

	b.ReportAllocs()
	for b.Loop() {
		workerID, _, ok := reserveWorker(registry, "project-7", "default", "")
		if !ok {
			b.Fatal("no worker reserved")
		}
		registry.IncrementProjectSlots("project-7", workerID)
	}
}

// BenchmarkAbortWorker aborts the waits of one disconnected worker on a node
// with 10,000 calls in flight.
func BenchmarkAbortWorker(b *testing.B) {
	channels := NewResultChannelRegistry()
	for i := range 10_000 {
		_, _ = channels.TryRegister(fmt.Sprintf("run-%d", i), "project", fmt.Sprintf("worker-%d", i%1000), "assignment", 1)
	}

	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		_, _ = channels.TryRegister("victim-run", "project", "victim", "assignment", 1)
		b.StartTimer()
		if aborted := channels.AbortWorker("project", "victim"); len(aborted) != 1 {
			b.Fatalf("aborted %d runs, want 1", len(aborted))
		}
	}
}
