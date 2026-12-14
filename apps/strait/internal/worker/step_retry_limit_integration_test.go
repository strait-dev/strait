//go:build integration

package worker_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// The job allows three attempts. A step's retry_max_attempts replaces that for
// its runs, and 0 leaves the job's in force.
func TestPIPE097_StepRetryMaxAttempts(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	projectID := testutil.ID("project-step-retries")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{
		ID: projectID, OrgID: testutil.ID("org-step-retries"), Name: "step retries",
	}))
	exec, q := newExecutor(t, env, srv.URL, 4, srv.Client())
	engine := pipelines.NewPipelineEngine(st, q, slog.New(slog.DiscardHandler))

	// startAt triggers a one step pipeline and puts its run at attempt. Each has
	// a job and endpoint of its own, so no circuit breaker holds one back.
	startAt := func(t *testing.T, retryMaxAttempts, attempt int) string {
		t.Helper()
		job := mustCreateJob(t, ctx, st, projectID, srv.URL+"/"+newID())
		require.Equal(t, 3, job.MaxAttempts)
		wf := testutil.MustCreatePipeline(t, ctx, st, &testutil.PipelineOpts{ProjectID: &projectID})
		require.NoError(t, st.CreatePipelineStep(ctx, &domain.PipelineStep{
			PipelineID: wf.ID, JobID: job.ID, StepRef: "only", StepType: domain.PipelineStepTypeJob,
			RetryMaxAttempts: retryMaxAttempts, RetryBackoff: domain.RetryBackoffFixed, RetryInitialDelaySecs: 3600,
		}))
		require.NoError(t, st.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
		wfRun, err := engine.TriggerPipeline(ctx, wf.ID, projectID, nil, domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		var runID string
		require.NoError(t, env.DB.Pool.QueryRow(ctx, `
			UPDATE runs r SET attempt = $2 FROM pipeline_step_runs s
			WHERE s.pipeline_run_id = $1 AND r.pipeline_step_run_id = s.id
			RETURNING r.id::text`, wfRun.ID, attempt).Scan(&runID))
		return runID
	}

	type outcome struct {
		Budget  int
		State   domain.RunStateName
		Attempt int
	}
	cases := []struct {
		name             string
		retryMaxAttempts int
		attempt          int
		want             outcome
		runID            string
	}{
		{
			name: "PIPE-097 an attempt below the step limit is retried", retryMaxAttempts: 5, attempt: 4,
			want: outcome{Budget: 5, State: domain.RunStateQueued, Attempt: 5},
		},
		{
			name: "PIPE-097 the attempt at the step limit is the last", retryMaxAttempts: 5, attempt: 5,
			want: outcome{Budget: 5, State: domain.RunStateDeadLetter, Attempt: 5},
		},
		{
			name: "PIPE-097 an attempt above the step limit is not retried", retryMaxAttempts: 5, attempt: 6,
			want: outcome{Budget: 5, State: domain.RunStateDeadLetter, Attempt: 6},
		},
		{
			name: "PIPE-097 a step limit lower than the job's wins", retryMaxAttempts: 2, attempt: 2,
			want: outcome{Budget: 2, State: domain.RunStateDeadLetter, Attempt: 2},
		},
		{
			name: "PIPE-097 0 inherits the job limit and retries below it", retryMaxAttempts: 0, attempt: 2,
			want: outcome{Budget: 3, State: domain.RunStateQueued, Attempt: 3},
		},
		{
			name: "PIPE-097 0 inherits the job limit and stops at it", retryMaxAttempts: 0, attempt: 3,
			want: outcome{Budget: 3, State: domain.RunStateDeadLetter, Attempt: 3},
		},
	}
	for i := range cases {
		cases[i].runID = startAt(t, cases[i].retryMaxAttempts, cases[i].attempt)
	}

	execCtx, cancel := context.WithCancel(ctx)
	running := tasks.New(t)
	running.Go(func() { exec.Run(execCtx) })
	defer running.Wait()
	defer cancel()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got outcome
			assert.Eventually(t, func() bool {
				err := env.DB.Pool.QueryRow(ctx, `SELECT max_attempts, state, attempt FROM runs WHERE id = $1`, tc.runID).
					Scan(&got.Budget, &got.State, &got.Attempt)
				return err == nil && got == tc.want
			}, 30*time.Second, 50*time.Millisecond)
			assert.Equal(t, tc.want, got)
		})
	}
}
