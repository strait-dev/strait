//go:build integration

package scheduler

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

const (
	herdSchedules = 1000
	herdProjects  = 10
	herdNodes     = 3
	// herdPoolSize keeps the three nodes under the server's 100 connections.
	herdPoolSize = 25
)

// herdTracer counts one node's round trips and transactions. A statement sent
// outside a transaction block is a transaction of its own.
type herdTracer struct {
	testutil.RoundTrips
	transactions atomic.Int64
}

func (h *herdTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if conn.PgConn().TxStatus() == 'I' {
		h.transactions.Add(1)
	}
	return h.RoundTrips.TraceQueryStart(ctx, conn, data)
}

// herdNode is one scheduler process: its own pool, queue and running scheduler.
type herdNode struct {
	pool   *pgxpool.Pool
	tracer *herdTracer
	cron   *CronScheduler
}

// TestTRIG025_CronHerdMeasurement reports what one minute boundary with 1,000 due
// schedules costs three scheduler nodes. It waits for a real boundary, so it
// runs only on request: STRAIT_CRON_HERD=1.
func TestTRIG025_CronHerdMeasurement(t *testing.T) {
	if os.Getenv("STRAIT_CRON_HERD") == "" {
		t.Skip("set STRAIT_CRON_HERD=1 to measure a minute boundary")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	tdb := cleanSchedulerIntegrationDB(t, ctx)

	// Seed and start inside one minute, so that nothing is a missed fire.
	if now := time.Now(); now.Second() > 30 {
		time.Sleep(time.Until(now.Truncate(time.Minute).Add(time.Minute + time.Second)))
	}
	seedCronHerd(t, ctx, tdb.Pool)

	nodes := make([]herdNode, herdNodes)
	for i := range nodes {
		nodes[i] = startHerdNode(t, ctx, tdb)
	}

	due := time.Now().Truncate(time.Minute).Add(time.Minute)
	time.Sleep(time.Until(due.Add(-2 * time.Second)))
	for _, node := range nodes {
		node.tracer.Reset()
		node.tracer.transactions.Store(0)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	latencies, peakConns, peakWaiting := watchCronHerd(t, ctx, tdb.Pool, nodes, due)
	runtime.ReadMemStats(&after)

	var trips, transactions int64
	for _, node := range nodes {
		trips += node.tracer.Count()
		transactions += node.tracer.transactions.Load()
	}
	require.Len(t, latencies, herdSchedules)
	slices.Sort(latencies)

	var duplicates int
	require.NoError(t, tdb.Pool.QueryRow(ctx,
		`SELECT count(*) - count(DISTINCT definition_id) FROM runs`).Scan(&duplicates))
	require.Zero(t, duplicates, "a schedule fired twice for one slot")

	t.Logf("schedules=%d projects=%d nodes=%d pool_per_node=%d", herdSchedules, herdProjects, herdNodes, herdPoolSize)
	t.Logf("round_trips=%d round_trips_per_fire=%.2f", trips, float64(trips)/herdSchedules)
	t.Logf("transactions=%d", transactions)
	t.Logf("peak_connections_held=%d peak_backends_waiting_on_a_lock=%d", peakConns, peakWaiting)
	t.Logf("due_to_admission p50=%s p99=%s max=%s",
		latencies[len(latencies)/2], latencies[len(latencies)*99/100], latencies[len(latencies)-1])
	// For benchstat. Allocations cover every node and the watcher.
	_, err := fmt.Fprintf(os.Stdout,
		"BenchmarkCronHerd 1 %d p50-ns %d p99-ns %.4f roundtrips/fire %d txs %d peak-conns %d B/fire %d allocs/fire\n",
		latencies[len(latencies)/2].Nanoseconds(), latencies[len(latencies)*99/100].Nanoseconds(),
		float64(trips)/herdSchedules, transactions, peakConns,
		(after.TotalAlloc-before.TotalAlloc)/herdSchedules, (after.Mallocs-before.Mallocs)/herdSchedules)
	require.NoError(t, err)
}

// seedCronHerd creates the schedules spread evenly over the projects.
func seedCronHerd(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	st := store.New(pool)
	projects := make([]string, herdProjects)
	for i := range projects {
		project := &domain.Project{ID: uuid.Must(uuid.NewV7()).String(), OrgID: uuid.Must(uuid.NewV7()).String(), Name: "herd"}
		require.NoError(t, st.CreateProject(ctx, project))
		projects[i] = project.ID
	}
	for i := range herdSchedules {
		require.NoError(t, st.CreateJob(ctx, &domain.Job{
			ID:          uuid.Must(uuid.NewV7()).String(),
			ProjectID:   projects[i%herdProjects],
			Name:        "herd job",
			Slug:        "herd-job-" + strconv.Itoa(i),
			Cron:        "* * * * *",
			EndpointURL: "https://example.com/herd",
			MaxAttempts: 3,
			TimeoutSecs: 60,
			Enabled:     true,
		}))
	}
}

func startHerdNode(t *testing.T, ctx context.Context, tdb *testutil.TestDB) herdNode {
	t.Helper()
	tracer := &herdTracer{}
	cfg, err := pgxpool.ParseConfig(tdb.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = herdPoolSize
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	// As cmd builds it: store calls join the transaction on their context.
	st := store.NewWithContextRouting(pool)
	pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{})
	// A server that has been running has its route set up.
	require.NoError(t, pq.PrepareRouteForJob(ctx, &domain.Job{}))
	node := herdNode{pool: pool, tracer: tracer, cron: NewCronScheduler(st, pq, nil).WithAdvisoryLocker(st)}
	runCtx, cancel := context.WithCancel(ctx)
	var running conc.WaitGroup
	running.Go(func() { node.cron.Run(runCtx) })
	t.Cleanup(func() {
		cancel()
		running.Wait()
	})
	return node
}

// watchCronHerd polls until every schedule has its run and returns, per run, how
// long after the due time it became visible, the most connections the nodes held
// at once and the most backends seen waiting on a lock.
func watchCronHerd(t *testing.T, ctx context.Context, pool *pgxpool.Pool, nodes []herdNode, due time.Time) (latencies []time.Duration, peakConns int32, peakWaiting int) {
	t.Helper()
	done := make(chan struct{})
	var sampler conc.WaitGroup
	sampler.Go(func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			var held int32
			for _, node := range nodes {
				held += node.pool.Stat().AcquiredConns()
			}
			peakConns = max(peakConns, held)
		}
	})
	defer sampler.Wait()
	defer close(done)

	deadline := due.Add(2 * time.Minute)
	for len(latencies) < herdSchedules {
		require.True(t, time.Now().Before(deadline), "only %d of %d schedules fired", len(latencies), herdSchedules)
		var runs, waiting int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM runs),
			       (SELECT count(*) FROM pg_stat_activity
			        WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&runs, &waiting))
		seen := time.Since(due)
		for len(latencies) < min(runs, herdSchedules) {
			latencies = append(latencies, seen)
		}
		peakWaiting = max(peakWaiting, waiting)
		time.Sleep(5 * time.Millisecond)
	}
	// The losing nodes finish after the last run is written.
	time.Sleep(3 * time.Second)
	return latencies, peakConns, peakWaiting
}
