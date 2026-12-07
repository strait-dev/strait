//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SDK-092: the executor ends a child a run waits for, and the parent is queued
// again by the same statement, whatever the call answered.
func TestExecutorResumesTheParentOfAChildItEnds(t *testing.T) {
	answering := func(status int) func(t *testing.T) string {
		return func(t *testing.T) string {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			t.Cleanup(srv.Close)
			return srv.URL
		}
	}
	for _, tc := range []struct {
		name       string
		endpoint   func(t *testing.T) string
		dispatcher worker.WorkerRunDispatcher
		want       domain.RunStateName
	}{
		{name: "SDK-092 an HTTP response completes the child", endpoint: answering(http.StatusOK), want: domain.RunStateCompleted},
		{name: "SDK-092 an HTTP response fails the child", endpoint: answering(http.StatusBadRequest), want: domain.RunStateDeadLetter},
		{name: "SDK-092 a worker result completes the child", dispatcher: &successfulWorkerDispatcher{}, want: domain.RunStateCompleted},
		{name: "SDK-092 the execution timeout ends the child", dispatcher: &timeoutWorkerDispatcher{}, want: domain.RunStateDeadLetter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := mustEnv(t)
			mustCleanEnv(t, ctx)
			st := store.New(env.DB.Pool)
			q := newWorkerQueue(t, env)
			projectID := testutil.ID("project-child-resume")

			var job *domain.Job
			child := &domain.JobRun{ID: newID(), ProjectID: projectID}
			if tc.dispatcher == nil {
				job = mustCreateJob(t, ctx, st, projectID, tc.endpoint(t))
			} else {
				job = mustCreateWorkerModeJob(t, ctx, st, projectID)
				child.ExecutionMode, child.QueueName = domain.ExecutionModeWorker, "default"
			}
			job.MaxAttempts, job.TimeoutSecs = 1, 1
			require.NoError(t, st.UpdateJob(ctx, testutil.AccessProjectScope(projectID), job))

			running := domain.RunStateRunning
			parent := testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: &running})
			require.NoError(t, st.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
			child.JobID, child.ParentRunID = job.ID, parent.ID
			require.NoError(t, q.Enqueue(ctx, child))
			testutil.MustAwaitChild(t, ctx, st, parent, child.ID)

			pool := worker.NewPool(1)
			exec := worker.NewExecutor(worker.ExecutorConfig{
				Pool:                pool,
				Queue:               q,
				Store:               st,
				TxPool:              env.DB.Pool,
				HTTPClient:          &http.Client{Timeout: 5 * time.Second},
				PollInterval:        50 * time.Millisecond,
				HeartbeatInterval:   50 * time.Millisecond,
				WebhookMaxAttempts:  1,
				MaxDequeueBatchSize: 1,
				JWTSigningKey:       integrationRunTokenKey,
				QueueSnapshotter:    staticQueueSnapshotter{queues: []domain.WorkerQueueRef{{ProjectID: projectID, QueueName: "default"}}},
				WorkerDispatcher:    tc.dispatcher,
			})
			execCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				exec.Run(execCtx)
			}()
			t.Cleanup(func() {
				cancel()
				<-done
				exec.CloseCache()
				_ = pool.Shutdown(context.Background())
			})

			var ended domain.RunStateName
			require.Eventually(t, func() bool {
				got, err := st.GetRun(ctx, child.ID)
				if err != nil {
					return false
				}
				ended = got.Status
				return ended.IsTerminal()
			}, 20*time.Second, 20*time.Millisecond)
			assert.Equal(t, tc.want, ended)

			// No wait: the resume committed with the child's end.
			var resumed int
			require.NoError(t, env.DB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM run_events WHERE run_id = $1 AND data ->> 'from' = 'waiting' AND data ->> 'to' = 'queued'`,
				parent.ID).Scan(&resumed))
			assert.Equal(t, 1, resumed)
		})
	}
}
