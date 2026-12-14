//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// BenchmarkDispatchPool measures what the pool adds to a run: a submit to a pool that always
// has work, and one submit at a time on an idle pool, until the task ended.
func BenchmarkDispatchPool(b *testing.B) {
	for _, workers := range []int{8, 100} {
		b.Run("submit/workers="+strconv.Itoa(workers), func(b *testing.B) {
			p := NewPool(workers)
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				ctx := context.WithoutCancel(b.Context())
				for pb.Next() {
					p.submit(ctx, func() {}, func() {})
				}
			})
			require.NoError(b, p.Shutdown(context.Background()))
		})
	}
	b.Run("submit and wait", func(b *testing.B) {
		p := NewPool(8)
		ctx := context.WithoutCancel(b.Context())
		ended := make(chan struct{}, 1)
		b.ReportAllocs()
		for b.Loop() {
			p.submit(ctx, func() {}, func() { ended <- struct{}{} })
			<-ended
		}
		require.NoError(b, p.Shutdown(context.Background()))
	})
}

// BenchmarkDispatchPrefetch measures the reads before a dispatch: the endpoint guards with an
// empty cache, and the inputs of the headers. A read of 0 shows the cost of the fan-out alone,
// and one of 1 ms shows that the reads still run together.
func BenchmarkDispatchPrefetch(b *testing.B) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })

	for _, read := range []time.Duration{0, time.Millisecond} {
		mock := &mockExecutorStore{
			canDispatchFn: func(context.Context, string, time.Time) (bool, *time.Time, error) {
				time.Sleep(read)
				return true, nil, nil
			},
			getEndpointHealthScoreFn: func(context.Context, string) (*domain.EndpointHealthScore, error) {
				time.Sleep(read)
				return nil, nil
			},
			getJobHealthStatsFn: func(context.Context, string, time.Time) (*store.JobHealthStats, error) {
				time.Sleep(read)
				return &store.JobHealthStats{}, nil
			},
			listSecretsFn: func(context.Context, string, string) ([]domain.JobSecret, error) {
				time.Sleep(read)
				return nil, nil
			},
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				time.Sleep(read)
				return nil, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: mock, AdaptiveTimeoutEnabled: true})
		exec.endpointGuardCache = nil // every call is a miss
		b.Cleanup(exec.CloseCache)
		job := testJob("https://example.com/dispatch", 3, 30)
		ctx := context.WithoutCancel(b.Context())

		for _, guards := range []struct {
			name    string
			timeout int
		}{
			{name: "guards, 2 reads"},
			{name: "guards, 3 reads", timeout: 30}, // the third one is cached after the first time
		} {
			b.Run(guards.name+"/read="+read.String(), func(b *testing.B) {
				policy := executionPolicy{timeoutSecs: guards.timeout}
				b.ReportAllocs()
				for b.Loop() {
					exec.prefetchDispatchGuards(ctx, job, policy)
				}
			})
		}
		for _, attempt := range []int{1, 2} {
			b.Run("inputs, "+strconv.Itoa(attempt)+" reads/read="+read.String(), func(b *testing.B) {
				run := testRun(attempt)
				b.ReportAllocs()
				for b.Loop() {
					exec.dispatchSecretsCache = newExecutorMetadataCache(dispatchMetadataCacheTTL, cloneJobSecrets)
					if _, err := exec.dispatchInputs(ctx, job, run); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
