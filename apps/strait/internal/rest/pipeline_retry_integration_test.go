//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// pipelineRouteFixture is a server over the real engine and store, with one job.
type pipelineRouteFixture struct {
	db       *testutil.TestDB
	q        *store.Queries
	srv      *Server
	callback *pipelines.StepCallback
	project  string
	job      *domain.Job
}

func newPipelineRouteFixture(t *testing.T) *pipelineRouteFixture {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	q := store.NewWithContextRouting(appRoleScopedPool(t, db))
	logger := slog.New(slog.DiscardHandler)
	jobs := newTriggerLimitPgQueQueue(t, db)
	engine := pipelines.NewPipelineEngine(q, jobs, logger)
	callback := pipelines.NewStepCallback(q, engine, logger)
	srv := NewServer(ServerDeps{
		Config:           &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:            q,
		Queue:            jobs,
		PipelineCallback: callback,
		PipelineEngine:   engine,
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)

	f := &pipelineRouteFixture{db: db, q: q, srv: srv, callback: callback, project: testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())}
	f.insertProject(t, f.project)
	f.job = testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &f.project})
	return f
}

func (f *pipelineRouteFixture) insertProject(t *testing.T, id string) {
	t.Helper()
	_, err := f.db.Pool.Exec(context.Background(), `INSERT INTO projects (id, name) VALUES ($1, 'route project')`, id)
	require.NoError(t, err)
}

// failedPipeline triggers a pipeline of "first", "work" and "after", one after the other, completes
// "first" and fails "work", which fails the run.
func (f *pipelineRouteFixture) failedPipeline(t *testing.T) *domain.PipelineRun {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(t, ctx, f.q, &testutil.PipelineOpts{ProjectID: &f.project})
	for _, step := range []domain.PipelineStep{
		{PipelineID: wf.ID, StepRef: "first", StepType: domain.PipelineStepTypeJob, JobID: f.job.ID},
		{PipelineID: wf.ID, StepRef: "work", StepType: domain.PipelineStepTypeJob, JobID: f.job.ID, DependsOn: []string{"first"}},
		{PipelineID: wf.ID, StepRef: "after", StepType: domain.PipelineStepTypeJob, JobID: f.job.ID, DependsOn: []string{"work"}},
	} {
		require.NoError(t, testutil.AddPipelineStep(ctx, f.q, &step))
	}
	run, err := f.srv.pipelineEngine.TriggerPipeline(ctx, wf.ID, f.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)

	f.endStep(t, run.ID, "first", domain.RunStateCompleted)
	f.endStep(t, run.ID, "work", domain.RunStateFailed)
	status, _ := f.status(t, run.ID)
	require.Equal(t, domain.WfStatusFailed, status)
	return run
}

// endStep reports the end of the job run of a step.
func (f *pipelineRouteFixture) endStep(t *testing.T, runID, ref string, state domain.RunStateName) {
	t.Helper()
	ctx := context.Background()
	step, err := f.q.GetStepRunByPipelineRunAndRef(ctx, runID, ref)
	require.NoError(t, err)
	require.NoError(t, f.callback.OnJobRunTerminal(ctx, &domain.JobRun{
		ID: step.JobRunID, JobID: f.job.ID, ProjectID: f.project, PipelineStepRunID: step.ID, Status: state,
	}))
}

func (f *pipelineRouteFixture) post(t *testing.T, project, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, path, body, project))
	return w
}

func (f *pipelineRouteFixture) status(t *testing.T, runID string) (domain.PipelineRunStatus, map[string]domain.StepRunStatus) {
	t.Helper()
	run, err := f.q.GetPipelineRun(context.Background(), runID)
	require.NoError(t, err)
	statuses, err := f.q.ListStepRunStatusesByPipelineRun(context.Background(), runID)
	require.NoError(t, err)
	return run.Status, statuses
}

// TestIntegration_PipelineRetryRoutes pins that the retry and replay routes answer with a new linked run
// and leave the old one as it ended.
func TestIntegration_PipelineRetryRoutes(t *testing.T) {
	newRun := func(t *testing.T, w *httptest.ResponseRecorder, old *domain.PipelineRun) string {
		t.Helper()
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		var run Run
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
		require.NotEqual(t, old.ID, run.ID)
		require.NotNil(t, run.ReplayOfRunID)
		assert.Equal(t, old.ID, *run.ReplayOfRunID)
		return run.ID
	}
	assertUnchanged := func(t *testing.T, f *pipelineRouteFixture, old *domain.PipelineRun) {
		t.Helper()
		status, steps := f.status(t, old.ID)
		assert.Equal(t, domain.WfStatusFailed, status)
		assert.Equal(t, map[string]domain.StepRunStatus{
			"first": domain.StepCompleted, "work": domain.StepFailed, "after": domain.StepCanceled,
		}, steps)
	}

	for _, from := range []string{`{"from":"unfinished"}`, `{"from":"step","step":"work"}`} {
		t.Run("PIPE-135 PIPE-136 a replay "+from+" makes a new linked run that keeps the finished step", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			old := f.failedPipeline(t)

			run := newRun(t, f.post(t, f.project, "/v2/runs/"+old.ID+"/replay", from), old)

			status, steps := f.status(t, run)
			assert.Equal(t, domain.WfStatusRunning, status)
			assert.Equal(t, map[string]domain.StepRunStatus{
				"first": domain.StepCompleted, "work": domain.StepRunning, "after": domain.StepWaiting,
			}, steps)
			assertUnchanged(t, f, old)
		})
	}

	t.Run("PIPE-135 a run that is not over is refused", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		old := f.failedPipeline(t)
		run := newRun(t, f.post(t, f.project, "/v2/runs/"+old.ID+"/replay", `{"from":"step","step":"work"}`), old)

		w := f.post(t, f.project, "/v2/runs/"+run+"/replay", `{"from":"step","step":"first"}`)

		assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	})

	t.Run("PIPE-135 PIPE-137 another project cannot retry or replay the run", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		old := f.failedPipeline(t)
		other := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		f.insertProject(t, other)

		for _, from := range []string{`{"from":"start"}`, `{"from":"unfinished"}`, `{"from":"step","step":"work"}`} {
			w := f.post(t, other, "/v2/runs/"+old.ID+"/replay", from)
			assert.Equal(t, http.StatusNotFound, w.Code, from+": "+w.Body.String())
		}
		w := f.post(t, other, "/v2/runs/bulk-replay", `{"run_ids":["`+old.ID+`"],"from":"unfinished"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"replayed":0`)
		assertUnchanged(t, f, old)
		assert.Equal(t, 1, f.countRuns(t))
	})

	t.Run("PIPE-137 a bulk replay makes a new linked run for each run", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		first, second := f.failedPipeline(t), f.failedPipeline(t)

		w := f.post(t, f.project, "/v2/runs/bulk-replay", `{"run_ids":["`+first.ID+`","`+second.ID+`"],"from":"unfinished"}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"replayed":2`)
		var linked int
		require.NoError(t, f.db.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM runs WHERE kind = 'pipeline' AND replay_of_run_id = ANY($1::uuid[]) AND state = 'running'`,
			[]string{first.ID, second.ID}).Scan(&linked))
		assert.Equal(t, 2, linked)
		assertUnchanged(t, f, first)
		assertUnchanged(t, f, second)
	})
}

func (f *pipelineRouteFixture) countRuns(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM runs WHERE kind = 'pipeline'`).Scan(&n))
	return n
}
