//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/worker"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc/pool"
	"github.com/stretchr/testify/require"
)

// healthQueryCounter counts the health reads that reach the database.
type healthQueryCounter struct {
	*store.Queries
	reads   atomic.Int64
	running sync.WaitGroup
}

func (c *healthQueryCounter) GetJobHealthStats(ctx context.Context, jobID string, since time.Time) (*store.JobHealthStats, error) {
	c.reads.Add(1)
	c.running.Add(1)
	defer c.running.Done()
	return c.Queries.GetJobHealthStats(ctx, jobID, since)
}

// BenchmarkJobHealthAtCacheBoundary dispatches 2000 jobs continuously and times
// the health lookups of the first pass after a multiple of the cache TTL, where
// a cache keyed by time bucket misses for every job at once. dbreads/pass counts
// the reads started during that pass, on the dispatch path or off it.
func BenchmarkJobHealthAtCacheBoundary(b *testing.B) {
	const (
		jobCount    = 2000
		runsPerJob  = 100
		concurrency = 64
		ttl         = 4 * time.Second
		passEvery   = 250 * time.Millisecond
	)
	ctx := context.Background()
	env := mustEnv(b)
	require.NoError(b, env.Clean(ctx))

	poolCfg, err := pgxpool.ParseConfig(env.DB.ConnStr)
	require.NoError(b, err)
	poolCfg.MaxConns = 50
	dbPool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	require.NoError(b, err)
	b.Cleanup(dbPool.Close)
	queries := store.New(dbPool)

	projectID := newID()
	jobIDs := make([]string, jobCount)
	for i := range jobIDs {
		job := &domain.Job{
			ID: newID(), ProjectID: projectID, Name: "job-" + newID(), Slug: "slug-" + newID(),
			EndpointURL: "http://127.0.0.1:1", MaxAttempts: 1, TimeoutSecs: 30, Enabled: true,
			EndpointSigningSecret: integrationSigningValue,
		}
		require.NoError(b, queries.CreateJob(ctx, job))
		jobIDs[i] = job.ID
	}
	_, err = dbPool.Exec(ctx, `
		INSERT INTO runs (project_id, definition_id, state, failure_reason, created_at, started_at, finished_at)
		SELECT j.project_id, j.id, CASE WHEN g % 20 = 0 THEN 'failed' ELSE 'completed' END,
			CASE WHEN g % 20 = 0 THEN 'job_error' END, t.at, t.at, t.at + (g % 17) * interval '250 milliseconds'
		FROM jobs j
		CROSS JOIN generate_series(1, $1::int) g
		CROSS JOIN LATERAL (SELECT now() - g * (interval '23 hours' / $1::int) AS at) t`, runsPerJob)
	require.NoError(b, err)
	seedJobHealthReadModel(b, ctx, dbPool)
	_, err = dbPool.Exec(ctx, `ANALYZE`)
	require.NoError(b, err)

	counter := &healthQueryCounter{Queries: queries}
	workerPool := worker.NewPool(2)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:               workerPool,
		Queue:              newWorkerQueue(b, env),
		Store:              counter,
		TxPool:             dbPool,
		Publisher:          pubsub.NewRedisPublisher(env.Redis.Client),
		HTTPClient:         http.DefaultClient,
		PollInterval:       time.Hour,
		HeartbeatInterval:  time.Hour,
		JobHealthCacheTTL:  ttl,
		JWTSigningKey:      integrationRunTokenKey,
		WebhookMaxAttempts: 1,
	})
	b.Cleanup(func() {
		exec.CloseCache()
		// Reloads ahead of expiry run on their own goroutines.
		counter.running.Wait()
		_ = workerPool.Shutdown(context.Background())
	})

	dispatchAll := func(latencies []time.Duration) {
		p := pool.New().WithMaxGoroutines(concurrency)
		for i, id := range jobIDs {
			p.Go(func() {
				start := time.Now()
				if _, err := exec.HealthStatsForTest(ctx, id); err != nil {
					b.Error(err)
				}
				if latencies != nil {
					latencies[i] = time.Since(start)
				}
			})
		}
		p.Wait()
	}

	var all []time.Duration
	var reads int64
	for b.Loop() {
		time.Sleep(time.Until(time.Now().Truncate(ttl).Add(ttl)))
		boundary := time.Now().Truncate(ttl).Add(ttl)
		for time.Until(boundary) > passEvery {
			started := time.Now()
			dispatchAll(nil)
			time.Sleep(time.Until(started.Add(passEvery)))
		}
		time.Sleep(time.Until(boundary))

		latencies := make([]time.Duration, jobCount)
		before := counter.reads.Load()
		dispatchAll(latencies)
		reads += counter.reads.Load() - before
		all = append(all, latencies...)
	}

	slices.Sort(all)
	quantile := func(q float64) float64 {
		return float64(all[int(q*float64(len(all)-1))].Microseconds()) / 1000
	}
	b.ReportMetric(quantile(0.5), "p50-ms")
	b.ReportMetric(quantile(0.99), "p99-ms")
	b.ReportMetric(float64(reads)/float64(len(all)/jobCount), "dbreads/pass")
	b.ReportMetric(0, "ns/op")
}
