//go:build integration

package worker_test

import (
	"context"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/worker"
)

// sizedQueue notes the size and the time of each HTTP claim.
type sizedQueue struct {
	*queue.PgQueQueue
	mu    sync.Mutex
	sizes []int
	busy  time.Duration
}

func (q *sizedQueue) DequeueN(ctx context.Context, n int) ([]domain.JobRun, error) {
	start := time.Now()
	runs, err := q.PgQueQueue.DequeueN(ctx, n)
	q.mu.Lock()
	defer q.mu.Unlock()
	q.busy += time.Since(start)
	q.sizes = append(q.sizes, len(runs))
	return runs, err
}

// commits counts the transactions of the database so far. A backend reports its own once it has been idle
// for a second.
func commits(t *testing.T, env *testutil.TestEnv) int64 {
	t.Helper()
	time.Sleep(1500 * time.Millisecond)
	var n int64
	require.NoError(t, env.DB.Pool.QueryRow(context.Background(),
		`SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()`).Scan(&n))
	return n
}

// RUNS-418: what a backlog costs the database per run. The endpoint takes 50 to 150 ms, so the 100 slots finish
// about one run a millisecond.
func TestBacklogClaimCost(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(50*time.Millisecond + rand.N(100*time.Millisecond)) //nolint:gosec // spreads the ends of the runs
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	st := store.New(env.DB.Pool)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-claim-cost"), srv.URL)
	q := &sizedQueue{PgQueQueue: newWorkerQueue(t, env)}

	const count, slots = 2000, 100
	backlog := make([]*domain.JobRun, count)
	for i := range backlog {
		backlog[i] = &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, ExecutionMode: domain.ExecutionModeHTTP}
	}
	_, err := q.EnqueueBatch(ctx, backlog)
	require.NoError(t, err)

	pool := worker.NewPool(slots)
	wake := make(chan struct{}, 1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: q, Store: st, TxPool: env.DB.Pool, HTTPClient: loopbackHTTPClient(), Wake: wake,
		WakePollGap: 40 * time.Millisecond, MaxDequeueBatchSize: 50, CompletionWindow: 5 * time.Millisecond,
		PollInterval: time.Second, HeartbeatInterval: 5 * time.Second, WebhookMaxAttempts: 1,
		JWTSigningKey: integrationRunTokenKey, QueueSnapshotter: staticQueueSnapshotter{},
		JobCacheTTL: time.Minute, VersionCacheTTL: time.Minute, JobHealthCacheTTL: time.Minute, EndpointGuardCacheTTL: time.Minute,
	})
	t.Cleanup(exec.CloseCache)

	before, started := commits(t, env), time.Now()
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	group := tasks.New(t)
	group.Go(func() { exec.Run(runCtx) })
	wake <- struct{}{}
	require.Eventually(t, func() bool { return pool.CompletedTasks() >= count }, 60*time.Second, 5*time.Millisecond)
	took := time.Since(started)
	stop()
	group.Wait()
	spent := commits(t, env) - before

	taking := lo.Filter(q.sizes, func(n int, _ int) bool { return n > 0 })
	t.Logf("%d runs in %v (%.0f/s), %.0f commits per 1000 runs, %d claims of %.1f runs, claimer busy %.0f%%: %v",
		count, took.Round(time.Millisecond), count/took.Seconds(), float64(spent)*1000/count,
		len(taking), float64(lo.Sum(taking))/float64(len(taking)), 100*q.busy.Seconds()/took.Seconds(), lo.CountValues(q.sizes))
	assert.Equal(t, count, lo.Sum(q.sizes))
	assert.GreaterOrEqual(t, lo.Sum(taking)/len(taking), 7, "claims stay grouped under a backlog")
}
