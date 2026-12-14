//go:build integration

package main

import (
	"context"
	"encoding/json"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

var (
	chainingDB     *testutil.TestDB
	chainingDBOnce sync.Once
)

// chainingEnv runs an executor built the way the binary builds it, against an
// endpoint that succeeds on /ok and fails on /fail.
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
		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusBadRequest)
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
	engine := pipelines.NewPipelineEngine(env.queries, env.queue, slog.Default())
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

// pipeline creates a pipeline with one step that runs job.
func (e chainingEnv) pipeline(t *testing.T, slug string, job *domain.Job) *domain.Pipeline {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(t, ctx, e.queries, &testutil.PipelineOpts{ProjectID: &e.project, Slug: &slug})
	step := testutil.BuildPipelineStep(wf.ID, &testutil.PipelineStepOpts{JobID: &job.ID})
	require.NoError(t, e.queries.CreatePipelineStep(ctx, step))
	require.NoError(t, e.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	return wf
}

// endedRun stores a run that ended without an executor, as a run that its own
// code reported or a sweep ended.
func (e chainingEnv) endedRun(t *testing.T, job *domain.Job, status domain.RunStateName) *domain.JobRun {
	t.Helper()
	run := testutil.BuildRun(job, nil)
	run.Status = status
	if status == domain.RunStateFailed || status == domain.RunStateDeadLetter {
		run.FailureReason = domain.FailureReasonJobError
	}
	require.NoError(t, e.queries.CreateRun(context.Background(), run))
	return run
}

// report delivers the end of run the way the API and the scheduler do.
func (e chainingEnv) report(t *testing.T, run *domain.JobRun) {
	t.Helper()
	callback := newChainingStepCallback(e.deps.config, e.queries, e.queue, e.deps.pipelineEngine, e.deps.stepCallback, e.deps.values.background)
	require.NoError(t, callback.OnJobRunTerminal(context.Background(), run))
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

func (e chainingEnv) chainedRuns(t *testing.T, sourceRunID string) []string {
	t.Helper()
	rows, err := chainingDB.Pool.Query(context.Background(),
		`SELECT definition_id::text FROM runs WHERE parent_run_id = $1 ORDER BY id`, sourceRunID)
	require.NoError(t, err)
	defer rows.Close()
	var jobs []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		jobs = append(jobs, id)
	}
	require.NoError(t, rows.Err())
	return jobs
}

func TestJobCompletionTriggers(t *testing.T) {
	env := newChainingEnv(t)
	ctx := context.Background()
	next := env.job(t, "next", "/ok", nil)
	// A second version, so that a chained run shows which one it was pinned to.
	next.Description = "second version"
	require.NoError(t, env.queries.UpdateJob(ctx, testutil.AccessProjectScope(next.ProjectID), next))
	next, err := env.queries.GetJob(ctx, next.ID)
	require.NoError(t, err)

	chained := func(t *testing.T, sourceRunID string) *domain.JobRun {
		t.Helper()
		require.Eventually(t, func() bool { return len(env.chainedRuns(t, sourceRunID)) > 0 },
			10*time.Second, 50*time.Millisecond, "no run was chained")
		var id string
		require.NoError(t, chainingDB.Pool.QueryRow(ctx,
			`SELECT id::text FROM runs WHERE parent_run_id = $1`, sourceRunID).Scan(&id))
		run, err := env.queries.GetRun(ctx, id)
		require.NoError(t, err)
		return run
	}

	t.Run("RUNS-236 a completed run starts the job its job chains to", func(t *testing.T) {
		first := env.job(t, "first", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = next.Slug })

		run := env.waitFinished(t, env.trigger(t, first).ID)

		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		got := chained(t, run.ID)
		assert.Equal(t, next.ID, got.JobID)
		assert.Equal(t, next.Version, got.JobVersion)
		assert.Equal(t, next.VersionID, got.JobVersionID)
		assert.Equal(t, 1, got.LineageDepth)
		assert.Equal(t, domain.TriggerJobChain, got.TriggeredBy)
		assert.JSONEq(t, `{"order":"42"}`, string(got.Payload))
		assert.NotNil(t, got.ExpiresAt)
	})

	t.Run("RUNS-237 a failed run starts the job its job chains to on failure", func(t *testing.T) {
		failing := env.job(t, "failing", "/fail", func(j *domain.Job) { j.OnFailureTriggerJob = next.Slug })

		run := env.waitFinished(t, env.trigger(t, failing).ID)

		require.True(t, run.Status.IsFailure(), run.Status)
		assert.Equal(t, domain.TriggerJobFailure, chained(t, run.ID).TriggeredBy)
	})

	t.Run("RUNS-147 a run that ends outside an executor chains on every failing final state", func(t *testing.T) {
		source := env.job(t, "ended-elsewhere", "/ok", func(j *domain.Job) { j.OnFailureTriggerJob = next.Slug })
		for _, status := range []domain.RunStateName{
			domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateDeadLetter,
		} {
			run := env.endedRun(t, source, status)
			env.report(t, run)
			assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID), status)
		}
		for _, status := range []domain.RunStateName{domain.RunStateCompleted, domain.RunStateCanceled} {
			run := env.endedRun(t, source, status)
			env.report(t, run)
			assert.Empty(t, env.chainedRuns(t, run.ID), status)
		}
	})

	t.Run("RUNS-266 a second report of the same end starts nothing more", func(t *testing.T) {
		target := env.job(t, "wf-step", "/ok", nil)
		wf := env.pipeline(t, "after-once", target)
		source := env.job(t, "reported-twice", "/ok", func(j *domain.Job) {
			j.OnCompleteTriggerJob = next.Slug
			j.OnCompleteTriggerPipeline = wf.Slug
		})
		run := env.endedRun(t, source, domain.RunStateCompleted)

		env.report(t, run)
		env.report(t, run)

		assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID))
		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, wf.ID))
	})

	t.Run("PIPE-021 a chain to a pipeline the project policy forbids starts no run", func(t *testing.T) {
		step := env.job(t, "policed-step", "/ok", nil)
		wf := env.pipeline(t, "policed", step)
		source := env.job(t, "to-policed", "/ok", func(j *domain.Job) { j.OnCompleteTriggerPipeline = wf.Slug })
		require.NoError(t, env.queries.UpsertPipelinePolicy(ctx, &domain.PipelinePolicy{
			ProjectID: env.project, ForbiddenStepTypes: []string{string(domain.PipelineStepTypeJob)},
		}))
		t.Cleanup(func() {
			assert.NoError(t, env.queries.UpsertPipelinePolicy(ctx, &domain.PipelinePolicy{ProjectID: env.project}))
		})

		env.report(t, env.endedRun(t, source, domain.RunStateCompleted))

		assert.Zero(t, env.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, wf.ID))
	})

	t.Run("RUNS-236 a chain to a job at its rate limit starts no run", func(t *testing.T) {
		limited := env.job(t, "limited", "/ok", func(j *domain.Job) {
			j.RateLimitMax, j.RateLimitWindowSecs = 1, 3600
		})
		source := env.job(t, "to-limited", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = limited.Slug })

		first, second := env.endedRun(t, source, domain.RunStateCompleted), env.endedRun(t, source, domain.RunStateCompleted)
		env.report(t, first)
		env.report(t, second)

		assert.Equal(t, []string{limited.ID}, env.chainedRuns(t, first.ID))
		assert.Empty(t, env.chainedRuns(t, second.ID))
	})
}

func TestJobCompletionTriggerDepth(t *testing.T) {
	env := newChainingEnv(t)
	ctx := context.Background()
	scope, err := store.NewProjectScope(env.project)
	require.NoError(t, err)
	limit := 2
	require.NoError(t, env.queries.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{MaxLineageDepth: &limit}))

	t.Run("RUNS-236 a job that chains to itself stops at the lineage depth limit", func(t *testing.T) {
		loop := env.job(t, "loop", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = "loop" })
		env.trigger(t, loop)
		runs := func() int { return env.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, loop.ID) }

		require.Eventually(t, func() bool { return runs() == 3 }, 30*time.Second, 50*time.Millisecond)
		assert.Never(t, func() bool { return runs() > 3 }, time.Second, 50*time.Millisecond)
	})

	t.Run("RUNS-236 a loop through a pipeline stops at the lineage depth limit", func(t *testing.T) {
		relayed := env.job(t, "relayed", "/ok", func(j *domain.Job) { j.OnCompleteTriggerPipeline = "relay" })
		wf := env.pipeline(t, "relay", relayed)
		env.trigger(t, relayed)
		pipelineRuns := func() int {
			return env.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, wf.ID)
		}

		require.Eventually(t, func() bool { return pipelineRuns() == 2 }, 30*time.Second, 50*time.Millisecond)
		assert.Never(t, func() bool { return pipelineRuns() > 2 }, time.Second, 50*time.Millisecond)
	})
}

// runningRun stores a run that is executing, with no executor behind it.
func (e chainingEnv) runningRun(t *testing.T, job *domain.Job) *domain.JobRun {
	t.Helper()
	run := testutil.BuildRun(job, nil)
	run.Status = domain.RunStateRunning
	require.NoError(t, e.queries.CreateRun(context.Background(), run))
	return run
}

// end moves a running run to the state the way a worker does, in one statement that also records
// the chain the run owes, and stops there: the process that moved it died before it chained.
func (e chainingEnv) end(t *testing.T, run *domain.JobRun, to domain.RunStateName) {
	t.Helper()
	fields := map[string]any{"finished_at": time.Now()}
	if to == domain.RunStateCompleted {
		fields["result"] = []byte(`{"order":"42"}`)
	} else {
		fields["error"] = "boom"
		fields["failure_reason"] = domain.FailureReasonJobError
	}
	require.NoError(t, e.queries.UpdateRunStatus(context.Background(), run.ID, domain.RunStateRunning, to, fields))
}

// relay builds the relay the scheduler runs.
func (e chainingEnv) relay() *scheduler.ChainRelay {
	callback := newChainingStepCallback(e.deps.config, e.queries, e.queue, e.deps.pipelineEngine, e.deps.stepCallback, e.deps.values.background)
	return scheduler.NewChainRelay(e.queries, callback, scheduler.ChainRelayConfig{Locker: e.queries})
}

func (e chainingEnv) makeDue(t *testing.T, runID string) {
	t.Helper()
	_, err := chainingDB.Pool.Exec(context.Background(),
		`UPDATE run_chains SET next_attempt_at = now() - interval '1 second' WHERE run_id = $1`, runID)
	require.NoError(t, err)
}

func (e chainingEnv) records(t *testing.T, runID string) int {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM run_chains WHERE run_id = $1`, runID)
}

// TestJobChainRelay holds RUNS-236 across a death between the commit that ends a run and the start
// of what it chains to: the move recorded the chain, and the relay starts it once.
func TestJobChainRelay(t *testing.T) {
	env := newChainingEnv(t)
	ctx := context.Background()
	next := env.job(t, "next", "/ok", nil)

	t.Run("RUNS-236 the relay starts the chain of a run whose process died after the commit", func(t *testing.T) {
		source := env.job(t, "died-after-commit", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = next.Slug })
		run := env.runningRun(t, source)
		env.end(t, run, domain.RunStateCompleted)
		require.Equal(t, 1, env.records(t, run.ID), "the move recorded the chain")
		require.Empty(t, env.chainedRuns(t, run.ID))

		require.NoError(t, env.relay().RunOnce(ctx))
		assert.Empty(t, env.chainedRuns(t, run.ID), "the process that ended the run has its grace period to start the chain")

		env.makeDue(t, run.ID)
		require.NoError(t, env.relay().RunOnce(ctx))
		require.NoError(t, env.relay().RunOnce(ctx))

		assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID))
		assert.Zero(t, env.records(t, run.ID))
		var payload string
		require.NoError(t, chainingDB.Pool.QueryRow(ctx,
			`SELECT payload::text FROM runs WHERE parent_run_id = $1`, run.ID).Scan(&payload))
		assert.JSONEq(t, `{"order":"42"}`, payload, "the chained run gets the result the run stored")
	})

	t.Run("RUNS-236 a chain the process had started before it died is not started again", func(t *testing.T) {
		source := env.job(t, "died-before-delete", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = next.Slug })
		run := env.runningRun(t, source)
		env.end(t, run, domain.RunStateCompleted)
		stored, err := env.queries.GetRun(ctx, run.ID)
		require.NoError(t, err)
		env.report(t, stored)
		require.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID))

		// The start deleted the record. A process that died between the start and the delete leaves it.
		_, err = chainingDB.Pool.Exec(ctx, `INSERT INTO run_chains (run_id, project_id, next_attempt_at) VALUES ($1, $2, now() - interval '1 second')`,
			run.ID, run.ProjectID)
		require.NoError(t, err)
		require.NoError(t, env.relay().RunOnce(ctx))

		assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID), "the key of the end holds")
		assert.Zero(t, env.records(t, run.ID))
	})

	t.Run("RUNS-237 the relay starts the failure chain of a run that ended in failure", func(t *testing.T) {
		source := env.job(t, "failed-then-died", "/ok", func(j *domain.Job) { j.OnFailureTriggerJob = next.Slug })
		run := env.runningRun(t, source)
		env.end(t, run, domain.RunStateFailed)
		env.makeDue(t, run.ID)

		require.NoError(t, env.relay().RunOnce(ctx))

		assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID))
		var triggeredBy string
		require.NoError(t, chainingDB.Pool.QueryRow(ctx,
			`SELECT triggered_by FROM runs WHERE parent_run_id = $1`, run.ID).Scan(&triggeredBy))
		assert.Equal(t, domain.TriggerJobFailure, triggeredBy)
		assert.Zero(t, env.records(t, run.ID))
	})

	t.Run("RUNS-236 the relay starts a chained pipeline once", func(t *testing.T) {
		target := env.job(t, "wf-target", "/ok", nil)
		wf := env.pipeline(t, "after-relay", target)
		source := env.job(t, "pipeline-source", "/ok", func(j *domain.Job) { j.OnCompleteTriggerPipeline = wf.Slug })
		run := env.runningRun(t, source)
		env.end(t, run, domain.RunStateCompleted)
		env.makeDue(t, run.ID)

		require.NoError(t, env.relay().RunOnce(ctx))
		stored, err := env.queries.GetRun(ctx, run.ID)
		require.NoError(t, err)
		env.report(t, stored)

		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, wf.ID))
		assert.Zero(t, env.records(t, run.ID))
	})

	t.Run("RUNS-236 a chain a limit refuses is dropped and not retried", func(t *testing.T) {
		limited := env.job(t, "relay-limited", "/ok", func(j *domain.Job) {
			j.RateLimitMax, j.RateLimitWindowSecs = 1, 3600
		})
		source := env.job(t, "to-relay-limited", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = limited.Slug })
		first, second := env.runningRun(t, source), env.runningRun(t, source)
		env.end(t, first, domain.RunStateCompleted)
		env.end(t, second, domain.RunStateCompleted)
		env.makeDue(t, first.ID)
		env.makeDue(t, second.ID)

		require.NoError(t, env.relay().RunOnce(ctx))

		assert.Equal(t, 1, len(env.chainedRuns(t, first.ID))+len(env.chainedRuns(t, second.ID)))
		assert.Zero(t, env.records(t, first.ID)+env.records(t, second.ID), "a refusal for good ends the chain")
	})

	t.Run("RUNS-236 an executor that ends a run chains it and leaves no record", func(t *testing.T) {
		source := env.job(t, "executor-source", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = next.Slug })
		run := env.waitFinished(t, env.trigger(t, source).ID)
		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		require.Eventually(t, func() bool { return len(env.chainedRuns(t, run.ID)) == 1 && env.records(t, run.ID) == 0 },
			10*time.Second, 50*time.Millisecond, "the executor chains the run and deletes its record")
	})
}

// stalledPipelines holds the first start it is given until release is closed, as an engine that is
// slow to create a run does, and lets every later start through.
type stalledPipelines struct {
	inner   *pipelines.PipelineEngine
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *stalledPipelines) TriggerPipeline(
	ctx context.Context,
	pipelineID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.PipelineRun, error) {
	s.once.Do(func() {
		close(s.entered)
		<-s.release
	})
	return s.inner.TriggerPipeline(ctx, pipelineID, projectID, payload, triggeredBy, stepOverrides, extraTags)
}

// TestJobChainPipelineStall holds RUNS-236 for a chained pipeline whose inline start is slower than
// the relay's grace: the relay starts the chain while the inline start still holds its claim, and
// the pipeline still gets one run.
func TestJobChainPipelineStall(t *testing.T) {
	env := newChainingEnv(t)
	ctx := context.Background()

	t.Run("RUNS-236 a stalled inline start and the relay start one pipeline run", func(t *testing.T) {
		target := env.job(t, "stall-target", "/ok", nil)
		wf := env.pipeline(t, "stall-pipeline", target)
		source := env.job(t, "stall-source", "/ok", func(j *domain.Job) { j.OnCompleteTriggerPipeline = wf.Slug })
		run := env.runningRun(t, source)
		env.end(t, run, domain.RunStateCompleted)
		stored, err := env.queries.GetRun(ctx, run.ID)
		require.NoError(t, err)

		stalled := &stalledPipelines{inner: env.deps.pipelineEngine, entered: make(chan struct{}), release: make(chan struct{})}
		chain := &chainStarter{Chain: runs.NewChain(env.queries, env.queue, stalled, runs.ChainConfig{})}
		inline := worker.NewOnCompleteTrigger(env.queries, chain, env.queries, chain, slog.Default()).WithLedger(env.queries)
		inlineDone := make(chan error, 1)
		go func() { inlineDone <- inline.TriggerOnComplete(ctx, stored, source, stored.Result) }()
		<-stalled.entered

		env.makeDue(t, run.ID)
		require.NoError(t, env.relay().RunOnce(ctx))
		require.Equal(t, 1, env.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, wf.ID),
			"the relay started the chain while the inline start was stalled")

		close(stalled.release)
		require.NoError(t, <-inlineDone)

		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, wf.ID),
			"the stalled start created a second pipeline run")
		assert.Zero(t, env.records(t, run.ID))
	})
}

// TestReaperEndedRunsChain holds a run the reaper ends to the chain of any other end: the scheduler
// takes the runs of a pass in one call, and that call chains each of them.
func TestReaperEndedRunsChain(t *testing.T) {
	env := newChainingEnv(t)
	ctx := context.Background()
	next := env.job(t, "next", "/ok", nil)

	t.Run("DUR-371 a run the reaper ends starts its failure chain in the same pass", func(t *testing.T) {
		source := env.job(t, "lost-its-heartbeat", "/ok", func(j *domain.Job) { j.OnFailureTriggerJob = next.Slug })
		run := env.runningRun(t, source)
		tag, err := chainingDB.Pool.Exec(ctx,
			`UPDATE run_attempts SET heartbeat_at = now() - interval '2 hours' WHERE run_id = $1 AND outcome IS NULL`, run.ID)
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected())
		callback := newChainingStepCallback(env.deps.config, env.queries, env.queue, env.deps.pipelineEngine, env.deps.stepCallback, env.deps.values.background)

		scheduler.NewReaper(env.queries, time.Second, time.Hour, 0, 0, false, callback).ReapOnce(ctx)

		ended, err := env.queries.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateDeadLetter, ended.Status)
		assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID), "no relay ran: the pass chained the run")
		assert.Zero(t, env.records(t, run.ID))
	})
}
