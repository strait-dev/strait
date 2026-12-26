package groupcommit

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// statementTime stands for one commit on a fast disk: the flush of the write-ahead log is most of a save.
const statementTime = 400 * time.Microsecond

// BenchmarkGroup sends items from many callers at once through one group whose statement takes statementTime,
// and reports how many statements each item cost (the commits for each save of journal-prototype.md).
func BenchmarkGroup(b *testing.B) {
	var statements atomic.Int64
	g := New(func(_ context.Context, items []int) ([]int, error) {
		statements.Add(1)
		time.Sleep(statementTime)
		return items, nil
	})
	ctx := context.Background()
	b.SetParallelism(16)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := g.Add(ctx, 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.ReportMetric(float64(statements.Load())/float64(b.N), "statements/item")
}

// BenchmarkGroupSteady has 64 calls that each run code for 20 to 40 ms between two items, about 2,000 items a
// second in all, as the step saves of busy workflow calls do. It reports the statements of each item and the p99
// of one item.
func BenchmarkGroupSteady(b *testing.B) {
	for _, gap := range []time.Duration{0, 2500 * time.Microsecond} {
		b.Run("gap="+gap.String(), func(b *testing.B) { benchmarkSteady(b, gap) })
	}
}

func benchmarkSteady(b *testing.B, gap time.Duration) {
	b.Helper()
	var statements atomic.Int64
	g := NewLimited(func(_ context.Context, items []int) ([]int, error) {
		statements.Add(1)
		time.Sleep(statementTime)
		return items, nil
	}, Limits[int]{Gap: gap})
	ctx := context.Background()
	var (
		mu    sync.Mutex
		took  []time.Duration
		calls atomic.Int64
	)
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		random := rand.New(rand.NewPCG(uint64(calls.Add(1)), 1))
		mine := make([]time.Duration, 0, 64)
		for pb.Next() {
			time.Sleep(20*time.Millisecond + time.Duration(random.Int64N(int64(20*time.Millisecond))))
			start := time.Now()
			if _, err := g.Add(ctx, 1); err != nil {
				b.Error(err)
				return
			}
			mine = append(mine, time.Since(start))
		}
		mu.Lock()
		took = append(took, mine...)
		mu.Unlock()
	})
	b.StopTimer()
	b.ReportMetric(float64(statements.Load())/float64(b.N), "statements/item")
	slices.Sort(took)
	if n := len(took); n > 0 {
		b.ReportMetric(float64(took[n*99/100].Microseconds())/1000, "p99-ms")
	}
}

// BenchmarkGroupLone sends items one after the other from one caller: a lone save must not wait for company.
func BenchmarkGroupLone(b *testing.B) {
	g := New(func(_ context.Context, items []int) ([]int, error) {
		time.Sleep(statementTime)
		return items, nil
	})
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := g.Add(ctx, 1); err != nil {
			b.Fatal(err)
		}
	}
}
