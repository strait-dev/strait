//go:build integration

package runs_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// controlsEnv is one project with the controls of runs over the real kinds, wired as a server wires them.
type controlsEnv struct {
	integrationEnv

	controls *runs.Controls
	engine   *pipelines.PipelineEngine
	project  string
	scope    store.ProjectScope
	ofJob    *domain.Job
	// quota is the quota every replay of the project reads.
	quota *store.ProjectQuota
	// reaches is the answer of the environment check of a pipeline run.
	reaches bool
	// mayRunVersion is the answer of the check of another job version.
	mayRunVersion error
}

func newControlsEnv(t *testing.T) *controlsEnv {
	t.Helper()
	e := &controlsEnv{integrationEnv: newIntegrationEnv(t)}
	e.ofJob = e.job(t, "controls")
	e.project = e.ofJob.ProjectID
	scope, err := store.NewProjectScope(e.project)
	require.NoError(t, err)
	e.scope = scope
	require.NoError(t, e.store.CreateProject(t.Context(), &domain.Project{ID: e.project, OrgID: uuid.NewString(), Name: "controls"}))

	logger := slog.New(slog.DiscardHandler)
	e.engine = pipelines.NewPipelineEngine(e.store, e.queue, logger)
	callback := pipelines.NewStepCallback(e.store, e.engine, logger)
	quotas := func(context.Context, string) (*store.ProjectQuota, error) { return e.quota, nil }
	admission := runs.Admission{Store: e.store, Queue: e.queue}

	jobs, err := runs.NewJobKind(runs.JobKindConfig{
		Store: e.store, Canceler: callback, Replays: e.store, Admission: admission, Quotas: quotas,
		MayRunVersion: func(context.Context, *domain.Job, *domain.Job) error { return e.mayRunVersion },
	})
	require.NoError(t, err)
	pipelineRuns, err := pipelines.NewRunKind(e.store, e.store, e.engine, callback)
	require.NoError(t, err)
	workflowRuns, err := workflows.NewRunKind(workflows.RunKindConfig{
		Store: e.store, Trees: e.store, Dependents: callback, Announce: e.queue.WorkflowQueued(), Admission: admission, Quotas: quotas,
		Create: store.WorkflowReplayRunCreator(func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
			return e.queue.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
				RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
			})
		}),
	})
	require.NoError(t, err)
	e.controls, err = runs.NewControls(runs.ControlsConfig{
		Store: e.store, Jobs: jobs, Pipelines: pipelineRuns, Workflows: workflowRuns, Locks: pipelineRuns, Quotas: quotas,
		ReachesPipelineRun: func(context.Context, store.TenantScope, *domain.PipelineRun) (bool, error) { return e.reaches, nil },
	})
	require.NoError(t, err)
	return e
}

// jobRun queues a run of the job below parent, or on its own.
func (e *controlsEnv) jobRun(t *testing.T, parent string) string {
	t.Helper()
	return testutil.MustEnqueueRun(t, t.Context(), e.queue, e.ofJob, &testutil.RunOpts{ParentRunID: &parent}).ID
}

// pipelineRun starts a pipeline of two steps, the second after the first.
func (e *controlsEnv) pipelineRun(t *testing.T) string {
	t.Helper()
	pipeline := testutil.MustCreatePipeline(t, t.Context(), e.store, &testutil.PipelineOpts{ProjectID: &e.project})
	for _, step := range []domain.PipelineStep{{StepRef: "first"}, {StepRef: "second", DependsOn: []string{"first"}}} {
		step.PipelineID, step.JobID, step.StepType = pipeline.ID, e.ofJob.ID, domain.PipelineStepTypeJob
		require.NoError(t, testutil.AddPipelineStep(t.Context(), e.store, &step))
	}
	run, err := e.engine.TriggerPipeline(t.Context(), pipeline.ID, e.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	return run.ID
}

func (e *controlsEnv) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := e.db.Pool.Exec(t.Context(), sql, args...)
	require.NoError(t, err)
}

// workflowRun writes a workflow with one version and a queued run of it.
func (e *controlsEnv) workflowRun(t *testing.T) string {
	t.Helper()
	workflow, version, run := uuid.NewString(), uuid.NewString(), domain.NewIDString()
	e.exec(t, `INSERT INTO workflows (id, project_id, slug) VALUES ($1::uuid, $2, 'wf-' || $1::uuid::text)`, workflow, e.project)
	e.exec(t, `INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0')`, version, e.project, workflow)
	e.exec(t, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflow, version)
	e.exec(t, `INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
			dispatch_mode, payload, triggered_by, tags, priority)
		VALUES ($1, $2, 'workflow', $3, $4, 'queued', 1, 3, 'default', 'worker', '{"order":1}', 'manual', '{"team":"a"}', 2)`,
		run, e.project, workflow, version)
	return run
}

// start puts a queued job run or workflow run in running.
func (e *controlsEnv) start(t *testing.T, kind domain.RunKind, id string) {
	t.Helper()
	if kind == domain.RunKindJob {
		e.move(t, id, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()})
		return
	}
	e.exec(t, `
		WITH r AS (UPDATE runs SET state = 'running', ready_generation = ready_generation + 1, started_at = now()
			WHERE id = $1 RETURNING ready_generation)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		SELECT $1, $2, 1, ready_generation, interval '1 hour', now() FROM r`, id, e.project)
}

// end puts a fresh run of any kind in a final status.
func (e *controlsEnv) end(t *testing.T, kind domain.RunKind, id string, to domain.RunStateName) {
	t.Helper()
	fields := map[string]any{"finished_at": time.Now()}
	if reason := testutil.FailureReasonFor(to); reason != domain.FailureReasonNone {
		fields["failure_reason"] = reason
	}
	if kind == domain.RunKindPipeline {
		require.NoError(t, e.store.UpdatePipelineRunStatusScoped(t.Context(), e.scope, id, domain.WfStatusRunning,
			domain.PipelineRunStatus(to), fields))
		return
	}
	e.start(t, kind, id)
	e.move(t, id, domain.RunStateRunning, to, fields)
}

func (e *controlsEnv) state(t *testing.T, id string) domain.RunStateName {
	t.Helper()
	var state string
	require.NoError(t, e.db.Pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, id).Scan(&state))
	return domain.RunStateName(state)
}

// stepJobRun is the job run of the first step of a pipeline run.
func (e *controlsEnv) stepJobRun(t *testing.T, pipelineRun string) string {
	t.Helper()
	step, err := e.store.GetStepRunByPipelineRunAndRefScoped(t.Context(), e.scope, pipelineRun, "first")
	require.NoError(t, err)
	require.NotEmpty(t, step.JobRunID)
	return step.JobRunID
}

// limitQueuedRuns gives the project a quota of queued runs.
func (e *controlsEnv) limitQueuedRuns(t *testing.T, limit int) {
	t.Helper()
	e.exec(t, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)
		ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = $2`, e.project, limit)
	e.quota = &store.ProjectQuota{ProjectID: e.project, MaxQueuedRuns: limit}
}

// replaysOf counts the runs that name the run as the one they run again.
func (e *controlsEnv) replaysOf(t *testing.T, run string) int {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM runs r WHERE $1::text IN (r.replay_of_run_id::text, to_jsonb(r)->>'retry_of_run_id')`, run)
}

// kindCase makes a run of one kind that has not ended.
type kindCase struct {
	kind domain.RunKind
	// live is the status of a run that goes on: a pipeline run has no queued one.
	live domain.RunStateName
	make func(*controlsEnv, *testing.T) string
}

func kindCases() []kindCase {
	return []kindCase{
		{domain.RunKindJob, domain.RunStateQueued, func(e *controlsEnv, t *testing.T) string { t.Helper(); return e.jobRun(t, "") }},
		{domain.RunKindPipeline, domain.RunStateRunning, (*controlsEnv).pipelineRun},
		{domain.RunKindWorkflow, domain.RunStateQueued, (*controlsEnv).workflowRun},
	}
}

func assertRefusedIn(t *testing.T, err error, status domain.RunStateName) {
	t.Helper()
	require.ErrorIs(t, err, runs.ErrInvalidRunStatus)
	var invalid *runs.InvalidStatusError
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, status, invalid.Status)
}

func assertReplayedBy(t *testing.T, err error, first string) {
	t.Helper()
	require.ErrorIs(t, err, store.ErrRunAlreadyReplayed)
	var replayed *runs.AlreadyReplayedError
	require.ErrorAs(t, err, &replayed)
	assert.Equal(t, first, replayed.ReplayID)
}

func fromStart() runs.ReplayRequest { return runs.ReplayRequest{From: runs.ReplayFromStart} }
