package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

func TestHTTPCallRunTokenExpiry(t *testing.T) {
	t.Parallel()

	const jobTimeout = 30 * time.Second

	for name, tc := range map[string]struct {
		runTimeoutIn, startDeadlineIn time.Duration
		want                          time.Duration
	}{
		"ACC-Q10 the run timeout plus a margin":      {runTimeoutIn: 24 * time.Hour, want: 24*time.Hour + time.Minute},
		"ACC-Q10 the job timeout without one":        {want: jobTimeout + time.Minute},
		"ACC-Q10 a near start deadline is not it":    {startDeadlineIn: time.Second, want: jobTimeout + time.Minute},
		"ACC-Q10 a far start deadline is not it":     {startDeadlineIn: 24 * time.Hour, want: jobTimeout + time.Minute},
		"ACC-Q10 a run timeout inside the job's own": {runTimeoutIn: 5 * time.Second, want: 5*time.Second + time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var run domain.JobRun
			if tc.runTimeoutIn > 0 {
				run.DeadlineAt = new(time.Now().Add(tc.runTimeoutIn))
			}
			if tc.startDeadlineIn > 0 {
				run.ExpiresAt = new(time.Now().Add(tc.startDeadlineIn))
			}
			executor := &Executor{jwtSigningKey: testRunTokenKey}
			job := &domain.Job{ID: "job-1", TimeoutSecs: int(jobTimeout / time.Second)}
			run.ID, run.JobID, run.Attempt, run.ClaimGeneration = "run-1", job.ID, 1, 1

			target, _, err := executor.httpCall(context.Background(), "https://example.com", job, &run, nil)
			require.NoError(t, err)

			metered, ok := target.(meteredTarget)
			require.True(t, ok)
			call, ok := metered.next.(*dispatch.HTTPTarget)
			require.True(t, ok)
			assert.WithinDuration(t, time.Now().Add(tc.want), call.RunTokenExpiresAt, 2*time.Second)
		})
	}
}

// handedRunDispatcher keeps the run the executor hands to the worker plane, which is what
// the worker's run token is minted from.
type handedRunDispatcher struct {
	fakeWorkerDispatcher

	run domain.JobRun
}

func (d *handedRunDispatcher) WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error) {
	d.run = *run
	return d.fakeWorkerDispatcher.WorkerDispatch(ctx, run, job)
}

// TestPipelineStepRunTokenExpiry pins that a step allowed to run longer than its job is
// handed a token that lasts as long, on both dispatch paths.
func TestPipelineStepRunTokenExpiry(t *testing.T) {
	t.Parallel()

	const jobTimeoutSecs = 30

	cases := map[string]struct {
		stepTimeoutSecs int
		runTimeoutIn    time.Duration
		want            time.Duration
	}{
		"ACC-Q10 a step timeout longer than the job's":   {stepTimeoutSecs: 120, want: 3 * time.Minute},
		"ACC-Q10 a shorter step keeps the job's":         {stepTimeoutSecs: 10, want: 90 * time.Second},
		"ACC-Q10 a step without a timeout":               {want: 90 * time.Second},
		"ACC-Q10 a run timeout still bounds a long step": {stepTimeoutSecs: 120, runTimeoutIn: 45 * time.Second, want: 105 * time.Second},
	}
	stepStore := func(stepTimeoutSecs int, job *domain.Job) *mockExecutorStore {
		return &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil },
			getPipelineStepRunFn: func(context.Context, string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "wsr", PipelineRunID: "wr", StepRef: "a"}, nil
			},
			getPipelineRunFn: func(context.Context, string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr", PipelineID: "wf", PipelineVersion: 1}, nil
			},
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "a", TimeoutSecsOverride: stepTimeoutSecs}}, nil
			},
		}
	}
	stepRun := func(runTimeoutIn time.Duration) *domain.JobRun {
		run := testRun(1)
		run.PipelineStepRunID = "wsr"
		if runTimeoutIn > 0 {
			run.DeadlineAt = new(time.Now().Add(runTimeoutIn))
		}
		return run
	}

	for name, tc := range cases {
		t.Run("http "+name, func(t *testing.T) {
			t.Parallel()
			var token string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				token = r.Header.Get(dispatch.HeaderRunToken)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			job := testJob(server.URL, 1, jobTimeoutSecs)
			exec := newTestExecutor(t, stepStore(tc.stepTimeoutSecs, job), &mockExecQueue{}, time.Hour, server.Client())

			exec.execute(context.Background(), stepRun(tc.runTimeoutIn))

			claims, err := straitcrypto.ParseRunToken(testRunTokenKey, token, time.Now)
			require.NoError(t, err)
			assert.WithinDuration(t, time.Now().Add(tc.want), claims.ExpiresAt.Time, 2*time.Second)
		})

		t.Run("worker "+name, func(t *testing.T) {
			t.Parallel()
			job := testJob("https://example.com", 1, jobTimeoutSecs)
			job.ExecutionMode = domain.ExecutionModeWorker
			exec := newTestExecutor(t, stepStore(tc.stepTimeoutSecs, job), &mockExecQueue{}, time.Hour, http.DefaultClient)
			workers := &handedRunDispatcher{}
			exec.workerDispatcher = workers

			exec.execute(context.Background(), stepRun(tc.runTimeoutIn))

			require.Equal(t, int32(1), workers.calls.Load())
			expiry := domain.RunTokenExpiry(&workers.run, job.TimeoutSecs, time.Now())
			assert.WithinDuration(t, time.Now().Add(tc.want), expiry, 2*time.Second)
		})
	}
}

func TestHTTPCallRefusesPlaintextWhenEndpointRequireTLS(t *testing.T) {
	t.Parallel()
	job := testJob("http://example.com/hook", 1, 30)
	run := testRun(1)
	executor := &Executor{jwtSigningKey: testRunTokenKey, endpointRequireTLS: true}

	_, _, err := executor.httpCall(context.Background(), job.EndpointURL, job, run, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "ENDPOINT_REQUIRE_TLS")
}
