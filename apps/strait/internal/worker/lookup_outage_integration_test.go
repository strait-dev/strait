//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// jobLookupOutage fails the first read of a job the way a restarting database does.
type jobLookupOutage struct {
	*store.Queries
	failed atomic.Bool
}

func (s *jobLookupOutage) GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error) {
	if s.failed.CompareAndSwap(false, true) {
		return nil, &pgconn.PgError{Code: "57P01", Message: "terminating connection due to administrator command"}
	}
	return s.Queries.GetJobScoped(ctx, scope, id)
}

func TestDatabaseBlipBeforeTheCallKeepsTheRun(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(server.Close)
	st := store.New(env.DB.Pool)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-blip"), server.URL)
	run, err := st.GetRun(ctx, dequeuedRun(t, env, job).ID)
	require.NoError(t, err)
	pool := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: newWorkerQueue(t, env), Store: &jobLookupOutage{Queries: st}, TxPool: env.DB.Pool,
		HTTPClient: loopbackHTTPClient(), PollInterval: time.Hour, HeartbeatInterval: time.Hour,
		JWTSigningKey: integrationRunTokenKey,
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})

	t.Run("RUNS-141 one failed job read before the call does not end a run with attempts left", func(t *testing.T) {
		exec.ExecuteForTest(ctx, run)

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.False(t, got.Status.IsTerminal(), "the run ended %s: %s", got.Status, got.Error)
	})
}
