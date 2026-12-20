//go:build integration

package worker_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/netfault"
	"strait/internal/usage"
	"strait/internal/worker"
)

// newCutNode is an executor whose connections to the database go through proxy, so that a test can cut
// them at one statement, as a failover or a load balancer does: the client gets no message.
func newCutNode(t *testing.T, env *testutil.TestEnv) (*worker.Executor, *netfault.Proxy) {
	t.Helper()
	cfg := env.DB.Pool.Config()
	proxy, err := netfault.New(net.JoinHostPort(cfg.ConnConfig.Host, strconv.Itoa(int(cfg.ConnConfig.Port))))
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	host, port, err := net.SplitHostPort(proxy.Addr())
	require.NoError(t, err)
	number, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)
	cfg.ConnConfig.Host, cfg.ConnConfig.Port, cfg.ConnConfig.Fallbacks = host, uint16(number), nil
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	slots := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool: slots, Queue: newWorkerQueue(t, env), Store: store.New(pool), TxPool: pool,
		HTTPClient: loopbackHTTPClient(), PollInterval: time.Hour, HeartbeatInterval: time.Hour,
		WebhookMaxAttempts: 1, JWTSigningKey: integrationRunTokenKey,
		RunCostRecorder: usage.NewRunCostRecorder(usage.NewCostPGStore(pool), nil, nil),
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = slots.Shutdown(context.Background())
	})
	return exec, proxy
}

// runTrace is what the moves of one run left behind.
type runTrace struct {
	State      domain.RunStateName
	Attempt    int
	Generation int64
	Events     int // run.state_changed, one of them of the claim
	Changes    int // the rows of the timeline, one of them of the claim
	Webhooks   int
	Costs      int
}

func readRunTrace(t *testing.T, env *testutil.TestEnv, runID string) runTrace {
	t.Helper()
	var got runTrace
	require.NoError(t, env.DB.Pool.QueryRow(context.Background(), `
		SELECT r.state, r.attempt, r.ready_generation,
			(SELECT count(*) FROM event_outbox WHERE aggregate_id = r.id::text AND topic = 'run.state_changed'),
			(SELECT count(*) FROM run_events WHERE run_id = r.id),
			(SELECT count(*) FROM webhook_deliveries WHERE run_id = r.id),
			(SELECT count(*) FROM billing_cost_events WHERE run_id = r.id)
				+ (SELECT count(*) FROM run_cost_owed WHERE run_id = r.id)
		FROM runs r WHERE r.id = $1`, runID).
		Scan(&got.State, &got.Attempt, &got.Generation, &got.Events, &got.Changes, &got.Webhooks, &got.Costs))
	return got
}

// Each case cuts every connection once: before the server read the write, or after it committed and
// before the client had the answer. Both leave the same rows, as one write without a cut does.
func TestRunMovesSurviveACutDatabaseConnection(t *testing.T) {
	const marker = "cut-connection-marker"
	ctx := context.Background()
	env := mustEnv(t)
	cuts := map[string]func(*netfault.Proxy, string) <-chan struct{}{
		"before the write was read": (*netfault.Proxy).CutRequest,
		"after the write committed": (*netfault.Proxy).CutAnswer,
	}
	for _, tc := range []struct {
		name string
		move func(exec *worker.Executor, run *domain.JobRun, job *domain.Job)
		want runTrace
	}{
		{
			name: "DUR-072 the result of a call",
			move: func(exec *worker.Executor, run *domain.JobRun, _ *domain.Job) { exec.ExecuteForTest(ctx, run) },
			want: runTrace{State: domain.RunStateCompleted, Attempt: 1, Generation: 1, Events: 2, Changes: 2, Webhooks: 1, Costs: 1},
		},
		{
			name: "RUNS-471 the requeue of a failed attempt",
			move: func(exec *worker.Executor, run *domain.JobRun, job *domain.Job) {
				exec.FailForTest(ctx, run, job, errors.New(marker))
			},
			want: runTrace{State: domain.RunStateQueued, Attempt: 2, Generation: 2, Events: 2, Changes: 2},
		},
		{
			name: "RUNS-472 the end of a run that could not be called",
			move: func(exec *worker.Executor, run *domain.JobRun, _ *domain.Job) {
				exec.SystemFailForTest(ctx, run, marker)
			},
			want: runTrace{State: domain.RunStateDeadLetter, Attempt: 1, Generation: 1, Events: 2, Changes: 2, Webhooks: 1},
		},
	} {
		for when, cut := range cuts {
			t.Run(tc.name+", cut "+when, func(t *testing.T) {
				mustCleanEnv(t, ctx)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte(`{"text":"` + marker + `"}`))
				}))
				t.Cleanup(server.Close)
				st := store.New(env.DB.Pool)
				job := mustCreateJob(t, ctx, st, testutil.ID("project-cut"), server.URL)
				_, err := env.DB.Pool.Exec(ctx, `UPDATE jobs SET webhook_url = 'https://example.com/hook' WHERE id = $1`, job.ID)
				require.NoError(t, err)
				job, err = st.GetJob(ctx, job.ID)
				require.NoError(t, err)
				run, err := st.GetRun(ctx, dequeuedRun(t, env, job).ID)
				require.NoError(t, err)
				run.ClaimGeneration = readRunTrace(t, env, run.ID).Generation // what the claim returns
				exec, proxy := newCutNode(t, env)

				happened := cut(proxy, marker)
				tc.move(exec, run, job)

				select {
				case <-happened:
				default:
					require.Fail(t, "no statement carried the marker, so nothing was cut")
				}
				assert.EventuallyWithT(t, func(c *assert.CollectT) {
					assert.Equal(c, tc.want, readRunTrace(t, env, run.ID))
				}, 5*time.Second, 50*time.Millisecond)
			})
		}
	}
}
