//go:build integration

package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"
)

// reopenFixture is a server over the real engine, with a two step pipeline whose first step failed.
type reopenFixture struct {
	db       *testutil.TestDB
	q        *store.Queries
	srv      *Server
	callback *workflow.StepCallback
	project  string
	job      *domain.Job
	run      *domain.WorkflowRun
}

func newReopenFixture(t *testing.T) *reopenFixture {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	q := store.NewWithContextRouting(appRoleScopedPool(t, db))
	logger := slog.New(slog.DiscardHandler)
	jobs := newTriggerLimitPgQueQueue(t, db)
	engine := workflow.NewWorkflowEngine(q, jobs, logger)
	callback := workflow.NewStepCallback(q, engine, logger)
	srv := NewServer(ServerDeps{
		Config:           &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:            q,
		Queue:            jobs,
		WorkflowCallback: callback,
		WorkflowEngine:   engine,
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "reopen project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	return &reopenFixture{db: db, q: q, srv: srv, callback: callback, project: projectID, job: job}
}

// failedPipeline triggers a pipeline of "work" and "after" and fails "work", which fails the run.
func (f *reopenFixture) failedPipeline(t *testing.T) *domain.WorkflowRun {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreateWorkflow(t, ctx, f.q, &testutil.WorkflowOpts{ProjectID: &f.project})
	for _, step := range []domain.WorkflowStep{
		{WorkflowID: wf.ID, StepRef: "work", StepType: domain.WorkflowStepTypeJob, JobID: f.job.ID},
		{WorkflowID: wf.ID, StepRef: "after", StepType: domain.WorkflowStepTypeJob, JobID: f.job.ID, DependsOn: []string{"work"}},
	} {
		require.NoError(t, f.q.CreateWorkflowStep(ctx, &step))
	}
	require.NoError(t, f.q.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
	run, err := f.srv.workflowEngine.TriggerWorkflow(ctx, wf.ID, f.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)

	work, err := f.q.GetStepRunByWorkflowRunAndRef(ctx, run.ID, "work")
	require.NoError(t, err)
	require.NoError(t, f.callback.OnJobRunTerminal(ctx, &domain.JobRun{
		ID: work.JobRunID, JobID: f.job.ID, ProjectID: f.project, WorkflowStepRunID: work.ID, Status: domain.RunStateFailed,
	}))
	got, err := f.q.GetWorkflowRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.WfStatusFailed, got.Status)
	f.run = got
	return got
}

func (f *reopenFixture) post(t *testing.T, project, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, path, "", project))
	return w
}

func (f *reopenFixture) status(t *testing.T, runID string) (domain.WorkflowRunStatus, map[string]domain.StepRunStatus) {
	t.Helper()
	run, err := f.q.GetWorkflowRun(context.Background(), runID)
	require.NoError(t, err)
	statuses, err := f.q.ListStepRunStatusesByWorkflowRun(context.Background(), runID)
	require.NoError(t, err)
	return run.Status, statuses
}

// TestIntegration_WorkflowStepReopenRoutes pins that the retry and replay routes work against the
// real store. Their handlers used to reset a step that ended with a write the store refuses, and
// to reopen a failed run along an edge the table does not list, so they answered 409 for every
// call; the tests of the handlers used a mock store and never saw it.
func TestIntegration_WorkflowStepReopenRoutes(t *testing.T) {
	t.Run("FSM-003 retry resets the failed step, reopens the run and starts the step again", func(t *testing.T) {
		f := newReopenFixture(t)
		run := f.failedPipeline(t)

		w := f.post(t, f.project, "/v1/workflow-runs/"+run.ID+"/steps/work/retry")

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		status, steps := f.status(t, run.ID)
		assert.Equal(t, domain.WfStatusRunning, status)
		assert.Equal(t, domain.StepRunning, steps["work"])
	})

	t.Run("FSM-004 replay resets a step and the steps after it", func(t *testing.T) {
		f := newReopenFixture(t)
		run := f.failedPipeline(t)

		w := f.post(t, f.project, "/v1/workflow-runs/"+run.ID+"/steps/work/replay-subtree")

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"reset_steps":2`)
		status, steps := f.status(t, run.ID)
		assert.Equal(t, domain.WfStatusRunning, status)
		assert.Equal(t, domain.StepRunning, steps["work"])
		assert.Equal(t, domain.StepWaiting, steps["after"])
	})

	t.Run("FSM-003 a step that has not ended cannot be retried", func(t *testing.T) {
		f := newReopenFixture(t)
		run := f.failedPipeline(t)
		require.Equal(t, http.StatusOK, f.post(t, f.project, "/v1/workflow-runs/"+run.ID+"/steps/work/retry").Code)

		w := f.post(t, f.project, "/v1/workflow-runs/"+run.ID+"/steps/work/retry")

		assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	})

	t.Run("FSM-003 a run that completed answers a conflict and stays completed", func(t *testing.T) {
		f := newReopenFixture(t)
		run := f.failedPipeline(t)
		_, err := f.db.Pool.Exec(context.Background(),
			`UPDATE workflow_runs SET status = 'completed' WHERE id = $1`, run.ID)
		require.NoError(t, err)

		w := f.post(t, f.project, "/v1/workflow-runs/"+run.ID+"/steps/work/retry")

		assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		status, steps := f.status(t, run.ID)
		assert.Equal(t, domain.WfStatusCompleted, status)
		assert.Equal(t, domain.StepFailed, steps["work"])
	})

	t.Run("FSM-003 another project cannot retry or replay the run", func(t *testing.T) {
		f := newReopenFixture(t)
		run := f.failedPipeline(t)
		other := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		_, err := f.db.Pool.Exec(context.Background(), `INSERT INTO projects (id, name) VALUES ($1, $2)`, other, "other project")
		require.NoError(t, err)

		for _, route := range []string{"retry", "replay-subtree"} {
			w := f.post(t, other, "/v1/workflow-runs/"+run.ID+"/steps/work/"+route)
			assert.Equal(t, http.StatusNotFound, w.Code, route+": "+w.Body.String())
		}
		status, steps := f.status(t, run.ID)
		assert.Equal(t, domain.WfStatusFailed, status)
		assert.Equal(t, domain.StepFailed, steps["work"])
	})
}
