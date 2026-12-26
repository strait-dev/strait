//go:build integration

package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

var (
	chainingDB     *testutil.TestDB
	chainingDBOnce sync.Once
)

// chainingEnv runs an executor built the way the binary builds it, against an
// endpoint that succeeds on /ok, refuses on /fail, errors on /broken and never answers on /slow.
type chainingEnv struct {
	queries *store.Queries
	queue   *queue.PgQueQueue
	project string
	url     string
	s3      *blobfake.S3
	deps    workerRuntimeDeps
}

func newChainingEnv(t *testing.T) chainingEnv {
	t.Helper()
	ctx := context.Background()
	chainingDBOnce.Do(func() {
		var err error
		chainingDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "cmdchaining")
		if err != nil {
			log.Fatalf("setup test db: %v", err)
		}
	})
	require.NotNil(t, chainingDB)
	require.NoError(t, chainingDB.CleanTables(ctx))

	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fail":
			w.WriteHeader(http.StatusBadRequest)
			return
		case "/broken":
			w.WriteHeader(http.StatusInternalServerError)
			return
		case "/slow":
			// The server sees that the caller left only once the body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"order":"42"}`))
	}))
	t.Cleanup(endpoint.Close)

	env := chainingEnv{
		queries: store.NewWithContextRouting(chainingDB.Pool),
		queue: queue.NewPgQueQueue(chainingDB.Pool, queue.NewPostgresRunWriter(chainingDB.Pool), queue.PgQueConfig{
			ConsumerName: "chaining-" + uuid.Must(uuid.NewV7()).String(),
		}),
		project: testutil.ID("project-chaining-" + uuid.Must(uuid.NewV7()).String()),
		url:     endpoint.URL,
		s3:      blobfake.New(),
	}
	objects, err := bigvalue.NewS3Objects(env.s3, bigvalue.S3Options{Bucket: "values"})
	require.NoError(t, err)
	values, err := bigvalue.New(store.NewScopedPool(chainingDB.Pool, chainingDB.Pool, false), objects, bigvalue.Options{})
	require.NoError(t, err)
	require.NoError(t, env.queries.CreateProject(ctx, &domain.Project{ID: env.project, OrgID: "org-chaining", Name: "chaining"}))
	engine := pipelines.NewPipelineEngine(env.queries, env.queue, slog.Default()).WithValues(values)
	steps := pipelines.NewStepCallback(env.queries, engine, slog.Default())
	env.deps = workerRuntimeDeps{
		config: &config.Config{
			PollerInterval:        25 * time.Millisecond,
			HeartbeatInterval:     time.Hour,
			StaleThreshold:        time.Hour,
			ExecutorHTTPTimeout:   10 * time.Second,
			MaxDequeueBatchSize:   10,
			AllowPrivateEndpoints: true,
			JWTSigningKey:         "chaining-test-signing-key-32-bytes!!",
		},
		queries:        env.queries,
		txPool:         chainingDB.Pool,
		db:             store.NewScopedPool(chainingDB.Pool, chainingDB.Pool, false),
		queue:          env.queue,
		stepCallback:   steps,
		pipelineEngine: engine,
		values:         bigValues{api: values, dispatch: values, timer: values, background: values},
		dispatch: pathRuntime{
			dataPath: dataPath{
				pool: chainingDB.Pool, db: store.NewScopedPool(chainingDB.Pool, chainingDB.Pool, false),
				queries: env.queries, queue: env.queue,
			},
			engine:       engine,
			stepCallback: steps,
		},
	}
	env.startExecutor(t)
	return env
}

func (e chainingEnv) startExecutor(t *testing.T) {
	t.Helper()
	pool := worker.NewPool(4)
	execCfg := buildExecutorConfig(e.deps, pool, make(chan struct{}, 1), nil, nil)
	// A nil *AdaptiveConcurrency is not a nil limit provider.
	execCfg.ConcurrencyLimit = nil
	exec := worker.NewExecutor(execCfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		exec.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		assert.NoError(t, exec.Shutdown(shutdownCtx))
		assert.NoError(t, pool.Shutdown(shutdownCtx))
		exec.CloseCache()
	})
}

func (e chainingEnv) job(t *testing.T, slug, path string, configure func(*domain.Job)) *domain.Job {
	t.Helper()
	endpoint := e.url + path
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &e.project, Slug: &slug, EndpointURL: &endpoint})
	job.MaxAttempts = 1
	job.EndpointSigningSecret = "chaining-test-endpoint-secret-32b"
	if configure != nil {
		configure(job)
	}
	require.NoError(t, e.queries.CreateJob(context.Background(), job))
	return job
}

func (e chainingEnv) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, chainingDB.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func (e chainingEnv) trigger(t *testing.T, job *domain.Job) *domain.JobRun {
	t.Helper()
	run := testutil.BuildRun(job, nil)
	require.NoError(t, e.queue.Enqueue(context.Background(), run))
	return run
}

func (e chainingEnv) waitFinished(t *testing.T, runID string) *domain.JobRun {
	t.Helper()
	var run *domain.JobRun
	require.Eventually(t, func() bool {
		var err error
		run, err = e.queries.GetRun(context.Background(), runID)
		return err == nil && run.Status.IsTerminal()
	}, 30*time.Second, 50*time.Millisecond)
	return run
}

// chain creates the two-step pipeline that runs second after first.
func (e chainingEnv) chain(t *testing.T, slug string, first, second *testutil.PipelineStepOpts) *domain.Pipeline {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(t, ctx, e.queries, &testutil.PipelineOpts{ProjectID: &e.project, Slug: &slug})
	firstRef, secondRef := "first", "second"
	first.StepRef, second.StepRef, second.DependsOn = &firstRef, &secondRef, []string{firstRef}
	for _, opts := range []*testutil.PipelineStepOpts{first, second} {
		require.NoError(t, testutil.AddPipelineStep(ctx, e.queries, testutil.BuildPipelineStep(wf.ID, opts)))
	}
	return wf
}

// runChain starts the pipeline and returns its run once it has ended.
func (e chainingEnv) runChain(t *testing.T, wf *domain.Pipeline, payload string) *domain.PipelineRun {
	t.Helper()
	ctx := context.Background()
	run, err := e.deps.pipelineEngine.TriggerPipeline(ctx, wf.ID, e.project, json.RawMessage(payload), domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var getErr error
		run, getErr = e.queries.GetPipelineRun(ctx, run.ID)
		return getErr == nil && run.Status.IsTerminal()
	}, 30*time.Second, 50*time.Millisecond)
	return run
}

// payloads are the payloads of the runs of job that the pipeline run started, oldest first.
func (e chainingEnv) payloads(t *testing.T, run *domain.PipelineRun, job *domain.Job) []string {
	t.Helper()
	rows, err := chainingDB.Pool.Query(context.Background(), `SELECT r.payload::text FROM runs r
		JOIN pipeline_step_runs sr ON sr.id = r.pipeline_step_run_id
		WHERE sr.pipeline_run_id = $1 AND r.definition_id = $2 ORDER BY r.id`, run.ID, job.ID)
	require.NoError(t, err)
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return payloads
}

// TestJobChainAsPipeline holds one job after another to a pipeline of two steps: the version of the
// pipeline says what follows, and no setting of a job does.
func TestJobChainAsPipeline(t *testing.T) {
	env := newChainingEnv(t)
	first, failing, next := env.job(t, "first", "/ok", nil), env.job(t, "failing", "/fail", nil), env.job(t, "next", "/ok", nil)
	mapped := json.RawMessage(`{"order_id":"{{parent_outputs.first.order}}","customer":"{{customer.id}}"}`)
	keepGoing := domain.Continue

	t.Run("RUNS-236 the job after a completed one starts once with the mapped payload", func(t *testing.T) {
		wf := env.chain(t, "after-success", &testutil.PipelineStepOpts{JobID: &first.ID}, &testutil.PipelineStepOpts{JobID: &next.ID, Payload: mapped})

		run := env.runChain(t, wf, `{"customer":{"id":7}}`)

		require.Equal(t, domain.WfStatusCompleted, run.Status, run.Error)
		payloads := env.payloads(t, run, next)
		require.Len(t, payloads, 1)
		assert.JSONEq(t, `{"order_id":"42","customer":7,"parent_outputs":{"first":{"order":"42"}}}`, payloads[0])
	})

	t.Run("RUNS-236 a failed job does not start the one after it", func(t *testing.T) {
		wf := env.chain(t, "stops-at-failure", &testutil.PipelineStepOpts{JobID: &failing.ID}, &testutil.PipelineStepOpts{JobID: &next.ID})

		run := env.runChain(t, wf, `{}`)

		assert.Equal(t, domain.WfStatusFailed, run.Status)
		assert.Empty(t, env.payloads(t, run, next))
	})

	t.Run("RUNS-237 the job for a failure starts when the first one fails and only then", func(t *testing.T) {
		onFailure := json.RawMessage(`{"type":"step_status","step_ref":"first","status":"failed"}`)
		for slug, tc := range map[string]struct {
			job  *domain.Job
			want int
		}{"after-failure": {failing, 1}, "no-failure": {first, 0}} {
			wf := env.chain(t, slug,
				&testutil.PipelineStepOpts{JobID: &tc.job.ID, OnFailure: &keepGoing},
				&testutil.PipelineStepOpts{JobID: &next.ID, Condition: onFailure})

			run := env.runChain(t, wf, `{}`)

			assert.Equal(t, domain.WfStatusCompleted, run.Status, "%s: %s", slug, run.Error)
			assert.Len(t, env.payloads(t, run, next), tc.want, slug)
		}
	})

	t.Run("RUNS-147 the job for a failure starts once for each way the first one can fail", func(t *testing.T) {
		onFailure := json.RawMessage(`{"type":"step_status","step_ref":"first","status":"failed"}`)
		for slug, tc := range map[string]struct {
			path  string
			limit func(*domain.Job)
			end   domain.RunStateName
		}{
			"run-times-out":     {"/slow", func(j *domain.Job) { j.RunTimeoutSecs = 1 }, domain.RunStateTimedOut},
			"attempt-times-out": {"/slow", func(j *domain.Job) { j.TimeoutSecs = 1 }, domain.RunStateDeadLetter},
			"last-try-fails":    {"/broken", nil, domain.RunStateDeadLetter},
		} {
			job := env.job(t, slug, tc.path, tc.limit)
			wf := env.chain(t, "after-"+slug,
				&testutil.PipelineStepOpts{JobID: &job.ID, OnFailure: &keepGoing},
				&testutil.PipelineStepOpts{JobID: &next.ID, Condition: onFailure})

			run := env.runChain(t, wf, `{}`)

			var end string
			require.NoError(t, chainingDB.Pool.QueryRow(context.Background(),
				`SELECT state FROM runs WHERE project_id = $1 AND definition_id = $2`, env.project, job.ID).Scan(&end))
			assert.Equal(t, string(tc.end), end, slug)
			assert.Equal(t, domain.WfStatusCompleted, run.Status, "%s: %s", slug, run.Error)
			assert.Len(t, env.payloads(t, run, next), 1, slug)
		}
	})
}
