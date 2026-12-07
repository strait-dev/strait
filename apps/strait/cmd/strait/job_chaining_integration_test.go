//go:build integration

package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
	"strait/internal/workflow"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	}
	require.NoError(t, env.queries.CreateProject(ctx, &domain.Project{ID: env.project, OrgID: "org-chaining", Name: "chaining"}))
	engine := workflow.NewWorkflowEngine(env.queries, env.queue, slog.Default())
	steps := workflow.NewStepCallback(env.queries, engine, slog.Default())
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
		workflowEngine: engine,
		dispatch: dispatchRuntime{
			dataPath: dataPath{
				pool: chainingDB.Pool, db: store.NewScopedPool(chainingDB.Pool, chainingDB.Pool, false),
				queries: env.queries, queue: env.queue,
			},
			stepCallback: steps,
		},
	}
	env.startExecutor(t)
	env.startChainer(t)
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

// workflow creates a workflow with one step that runs job.
func (e chainingEnv) workflow(t *testing.T, slug string, job *domain.Job) *domain.Workflow {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreateWorkflow(t, ctx, e.queries, &testutil.WorkflowOpts{ProjectID: &e.project, Slug: &slug})
	step := testutil.BuildWorkflowStep(wf.ID, &testutil.WorkflowStepOpts{JobID: &job.ID})
	require.NoError(t, e.queries.CreateWorkflowStep(ctx, step))
	require.NoError(t, e.queries.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
	return wf
}

// endedRun ends a run without an executor, the way its own code or a sweep does.
func (e chainingEnv) endedRun(t *testing.T, job *domain.Job, status domain.RunStateName) *domain.JobRun {
	t.Helper()
	ctx := context.Background()
	run := testutil.BuildRun(job, nil)
	run.Status = domain.RunStateRunning
	require.NoError(t, e.queries.CreateRun(ctx, run))
	fields := map[string]any{"finished_at": time.Now().UTC()}
	if status == domain.RunStateFailed || status == domain.RunStateDeadLetter {
		fields["failure_reason"] = domain.FailureReasonJobError
	}
	require.NoError(t, e.queries.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, status, fields))
	return run
}

// chained waits until no chain is left to settle.
func (e chainingEnv) chained(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return e.count(t, `SELECT count(*) FROM run_chains`) == 0 },
		30*time.Second, 25*time.Millisecond, "chains were not settled")
}

func (e chainingEnv) startChainer(t *testing.T) {
	t.Helper()
	chainer := newRunChainer(e.deps.config, e.queries, e.queue, e.deps.workflowEngine)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		chainer.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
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
			env.chained(t)
			assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID), status)
		}
		for _, status := range []domain.RunStateName{domain.RunStateCompleted, domain.RunStateCanceled} {
			run := env.endedRun(t, source, status)
			env.chained(t)
			assert.Empty(t, env.chainedRuns(t, run.ID), status)
		}
	})

	t.Run("RUNS-266 a chain settled a second time starts nothing more", func(t *testing.T) {
		target := env.job(t, "wf-step", "/ok", nil)
		wf := env.workflow(t, "after-once", target)
		source := env.job(t, "reported-twice", "/ok", func(j *domain.Job) {
			j.OnCompleteTriggerJob = next.Slug
			j.OnCompleteTriggerWorkflow = wf.Slug
		})
		run := env.endedRun(t, source, domain.RunStateCompleted)
		env.chained(t)

		// As a consumer that died before it deleted the chain leaves it.
		_, err := chainingDB.Pool.Exec(ctx, `INSERT INTO run_chains (run_id, project_id) VALUES ($1, $2)`,
			run.ID, run.ProjectID)
		require.NoError(t, err)
		env.chained(t)

		assert.Equal(t, []string{next.ID}, env.chainedRuns(t, run.ID))
		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`, wf.ID))
	})

	t.Run("PIPE-021 a chain to a workflow the project policy forbids starts no run", func(t *testing.T) {
		step := env.job(t, "policed-step", "/ok", nil)
		wf := env.workflow(t, "policed", step)
		source := env.job(t, "to-policed", "/ok", func(j *domain.Job) { j.OnCompleteTriggerWorkflow = wf.Slug })
		require.NoError(t, env.queries.UpsertWorkflowPolicy(ctx, &domain.WorkflowPolicy{
			ProjectID: env.project, ForbiddenStepTypes: []string{string(domain.WorkflowStepTypeJob)},
		}))
		t.Cleanup(func() {
			assert.NoError(t, env.queries.UpsertWorkflowPolicy(ctx, &domain.WorkflowPolicy{ProjectID: env.project}))
		})

		env.endedRun(t, source, domain.RunStateCompleted)
		env.chained(t)

		assert.Zero(t, env.count(t, `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`, wf.ID))
	})

	t.Run("RUNS-236 a chain to a job at its rate limit starts no run", func(t *testing.T) {
		limited := env.job(t, "limited", "/ok", func(j *domain.Job) {
			j.RateLimitMax, j.RateLimitWindowSecs = 1, 3600
		})
		source := env.job(t, "to-limited", "/ok", func(j *domain.Job) { j.OnCompleteTriggerJob = limited.Slug })

		first := env.endedRun(t, source, domain.RunStateCompleted)
		env.chained(t)
		second := env.endedRun(t, source, domain.RunStateCompleted)
		env.chained(t)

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

	t.Run("RUNS-236 a loop through a workflow stops at the lineage depth limit", func(t *testing.T) {
		relayed := env.job(t, "relayed", "/ok", func(j *domain.Job) { j.OnCompleteTriggerWorkflow = "relay" })
		wf := env.workflow(t, "relay", relayed)
		env.trigger(t, relayed)
		workflowRuns := func() int {
			return env.count(t, `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`, wf.ID)
		}

		require.Eventually(t, func() bool { return workflowRuns() == 2 }, 30*time.Second, 50*time.Millisecond)
		assert.Never(t, func() bool { return workflowRuns() > 2 }, time.Second, 50*time.Millisecond)
	})
}
