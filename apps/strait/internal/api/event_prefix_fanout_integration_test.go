//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"
)

// statementCounter counts the statements a pool sends, which is the round trips of the request
// that uses it.
type statementCounter struct{ n atomic.Int64 }

func (c *statementCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return ctx
}

func (c *statementCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// countingAppRolePool is appRoleScopedPool with every statement counted.
func countingAppRolePool(t testing.TB, db *testutil.TestDB, counter *statementCounter) platformDefaultPool {
	t.Helper()
	cfg := db.Pool.Config()
	cfg.MaxConns = 10
	cfg.ConnConfig.Tracer = counter
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return platformDefaultPool{store.NewScopedPool(pool, pool, false)}
}

// maxStatementsPerResumedWait bounds the statements one resumed wait costs a prefix send, so a
// send of a thousand waits is about twenty thousand round trips and never grows with the number
// of waits it resumes. It measures 21 today.
const maxStatementsPerResumedWait = 30.0

// TestIntegration_EventPrefixFanout pins that one event resumes every workflow run waiting on a
// key prefix within a time budget, through the server's request transaction and a project bucket
// that fills its lease at the commit.
func TestIntegration_EventPrefixFanout(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	statements := &statementCounter{}
	pool := countingAppRolePool(t, db, statements)
	q := store.NewWithContextRouting(pool)
	bucket := queue.NewBackpressure(db.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    1000,
		DefaultRefillPerSec: 500,
		LocalLeaseSize:      32,
	}, true)
	runQueue := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool, queue.WithBackpressureController(bucket)),
		queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "api-event-fanout-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
		})
	definitions := workflow.NewDefinitionCache(workflow.WorkflowDefinitionCacheConfig{})
	engine := workflow.NewWorkflowEngine(q, runQueue, slog.Default()).WithDefinitionCache(definitions)
	callback := workflow.NewStepCallback(q, engine, slog.Default()).WithDefinitionCache(definitions)
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			RequestTimeout:      2 * time.Minute,
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:            q,
		TxPool:           pool,
		Queue:            runQueue,
		WorkflowEngine:   engine,
		WorkflowCallback: callback,
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "event fanout project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, runQueue.PrepareRouteForJob(ctx, job))

	slug := "fanout"
	wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID, Slug: &slug})
	wait := testutil.BuildWorkflowStep(wf.ID, nil)
	wait.JobID = ""
	wait.StepRef = "wait"
	wait.StepType = domain.WorkflowStepTypeWaitForEvent
	wait.EventKey = "fanout-{{run}}"
	wait.EventTimeoutSecs = 900
	require.NoError(t, q.CreateWorkflowStep(ctx, wait))
	after := testutil.BuildWorkflowStep(wf.ID, &testutil.WorkflowStepOpts{JobID: &job.ID, DependsOn: []string{"wait"}})
	after.StepRef = "after"
	require.NoError(t, q.CreateWorkflowStep(ctx, after))
	require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))

	park := func(t *testing.T, batch string, n int) {
		t.Helper()
		for i := range n {
			payload, err := json.Marshal(map[string]any{"run": fmt.Sprintf("%s-%06d", batch, i)})
			require.NoError(t, err)
			_, err = engine.TriggerWorkflow(ctx, wf.ID, projectID, payload, "test", nil, nil)
			require.NoError(t, err)
		}
	}
	waiting := func(t *testing.T, batch string) int {
		t.Helper()
		var n int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*)::int FROM event_triggers WHERE event_key LIKE $1 AND status = 'waiting'`, "fanout-"+batch+"-%").Scan(&n))
		return n
	}
	send := func(t *testing.T, batch string) (*httptest.ResponseRecorder, time.Duration) {
		t.Helper()
		w := httptest.NewRecorder()
		begin := time.Now()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/prefix/fanout-"+batch+"-/send", `{"payload":{"go":true}}`, projectID))
		return w, time.Since(begin)
	}

	// The prefix send lists up to a thousand waits, so the budget covers a full page.
	for _, n := range []int{100, 1000} {
		t.Run(fmt.Sprintf("TRIG-090 one event resumes %d waiting runs within the budget", n), func(t *testing.T) {
			batch := fmt.Sprintf("b%d", n)
			park(t, batch, n)
			require.Equal(t, n, waiting(t, batch))
			var before int
			require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*)::int FROM runs WHERE project_id = $1`, projectID).Scan(&before))

			statements.n.Store(0)
			w, took := send(t, batch)
			sent := statements.n.Load()

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var body struct {
				Resolved int `json:"resolved"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
			assert.Equal(t, n, body.Resolved)
			assert.Zero(t, waiting(t, batch), "every wait was received")
			// A hang of the request on itself ends at the request timeout, far over this.
			assert.Less(t, took, 60*time.Second, "one send of %d waits took %s", n, took)
			perWait := float64(sent) / float64(n)
			t.Logf("one send of %d waits took %s and %d statements, %.1f per wait", n, took, sent, perWait)
			assert.LessOrEqual(t, perWait, maxStatementsPerResumedWait, "round trips of one resumed wait")
			var after int
			require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*)::int FROM runs WHERE project_id = $1`, projectID).Scan(&after))
			assert.Equal(t, n, after-before, "each resumed run started its next step")
		})
	}
}
