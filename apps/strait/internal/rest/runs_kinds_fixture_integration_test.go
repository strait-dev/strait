//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// kindRuns is the API with a project that has a job, a pipeline of the steps first and second, and a workflow, and
// that makes runs of each of them.
type kindRuns struct {
	appRoleAPI

	project                          string
	job                              *domain.Job
	pipeline, workflow, workflowCode string
}

// allRunKinds are the kinds of run, each with the status a new run of the fixture is in.
var allRunKinds = map[domain.RunKind]domain.RunStateName{
	domain.RunKindJob: domain.RunStateQueued, domain.RunKindPipeline: domain.RunStateRunning, domain.RunKindWorkflow: domain.RunStateQueued,
}

func newKindRuns(t *testing.T) *kindRuns {
	t.Helper()
	k := &kindRuns{appRoleAPI: newAppRoleAPI(t), project: testutil.ID("run-kinds"), workflow: domain.NewIDString(), workflowCode: domain.NewIDString()}
	require.NoError(t, k.admin.CreateProject(t.Context(), &domain.Project{ID: k.project, OrgID: "org-run-kinds", Name: "run kinds"}))
	k.job = testutil.MustCreateJob(t, t.Context(), k.admin, &testutil.JobOpts{ProjectID: &k.project})
	pipeline := testutil.MustCreatePipeline(t, t.Context(), k.admin, &testutil.PipelineOpts{ProjectID: &k.project})
	k.pipeline = pipeline.ID
	k.exec(t, `UPDATE pipelines SET max_concurrent_runs = 100 WHERE id = $1`, k.pipeline)
	for _, step := range []domain.PipelineStep{{StepRef: "first"}, {StepRef: "second", DependsOn: []string{"first"}}} {
		step.PipelineID, step.JobID, step.StepType = k.pipeline, k.job.ID, domain.PipelineStepTypeJob
		require.NoError(t, testutil.AddPipelineStep(t.Context(), k.admin, &step))
	}
	k.exec(t, `INSERT INTO workflows (id, project_id, slug) VALUES ($1::uuid, $2, $1::uuid::text)`, k.workflow, k.project)
	k.exec(t, `INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0')`, k.workflowCode, k.project, k.workflow)
	k.exec(t, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, k.workflow, k.workflowCode)
	return k
}

func (k *kindRuns) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := k.db.Pool.Exec(t.Context(), sql, args...)
	require.NoError(t, err, sql)
}

// run makes a run of the kind that has not ended.
func (k *kindRuns) run(t *testing.T, kind domain.RunKind) string {
	t.Helper()
	switch kind {
	case domain.RunKindPipeline:
		return runOf(t, k.post("/v2/pipelines/"+k.pipeline+"/trigger", `{}`), http.StatusCreated).ID
	case domain.RunKindWorkflow:
		id := domain.NewIDString()
		k.exec(t, `INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
				dispatch_mode, payload, triggered_by, tags)
			VALUES ($1, $2, 'workflow', $3, $4, 'queued', 1, 3, 'default', 'worker', '{"order":1}', 'manual', '{"team":"a"}')`,
			id, k.project, k.workflow, k.workflowCode)
		return id
	default:
		return k.below(t, "")
	}
}

// below queues a run of the job that the run parent started, or none did.
func (k *kindRuns) below(t *testing.T, parent string) string {
	t.Helper()
	return testutil.MustEnqueueRun(t, t.Context(), k.srv.queue, k.job, &testutil.RunOpts{ParentRunID: &parent}).ID
}

// stepRun is the job run of the first step of a pipeline run.
func (k *kindRuns) stepRun(t *testing.T, pipelineRun string) string {
	t.Helper()
	var id string
	require.NoError(t, k.db.Pool.QueryRow(t.Context(),
		`SELECT job_run_id::text FROM pipeline_step_runs WHERE pipeline_run_id = $1 AND step_ref = 'first'`, pipelineRun).Scan(&id))
	return id
}

// start claims a queued job or workflow run.
func (k *kindRuns) start(t *testing.T, id string) {
	t.Helper()
	k.exec(t, `
		WITH r AS (UPDATE runs SET state = 'running', ready_generation = ready_generation + 1, started_at = now()
			WHERE id = $1 RETURNING ready_generation)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		SELECT $1, $2, 1, ready_generation, interval '1 hour', now() FROM r`, id, k.project)
}

// put writes the status of a run, with what the table asks for with it.
func (k *kindRuns) put(t *testing.T, id string, status domain.RunStateName) {
	t.Helper()
	var finished *time.Time
	if status.IsTerminal() {
		now := time.Now()
		finished = &now
	}
	k.exec(t, `UPDATE runs SET state = $2, failure_reason = NULLIF($3, ''), finished_at = $4 WHERE id = $1`,
		id, string(status), string(testutil.FailureReasonFor(status)), finished)
}

// ended makes a run of the kind that ended with the status.
func (k *kindRuns) ended(t *testing.T, kind domain.RunKind, status domain.RunStateName) string {
	t.Helper()
	id := k.run(t, kind)
	k.put(t, id, status)
	return id
}

func (k *kindRuns) state(t *testing.T, id string) domain.RunStateName {
	t.Helper()
	var state string
	require.NoError(t, k.db.Pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, id).Scan(&state))
	return domain.RunStateName(state)
}

func (k *kindRuns) replaysOf(t *testing.T, id string) int {
	t.Helper()
	return k.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, id)
}

// digest tells one state of every run and step of the project from another.
func (k *kindRuns) digest(t *testing.T) string {
	t.Helper()
	var digest string
	require.NoError(t, k.db.Pool.QueryRow(t.Context(), `
		SELECT md5(concat((SELECT string_agg(r::text, ',' ORDER BY r.id) FROM runs r),
			(SELECT string_agg(s::text, ',' ORDER BY s.id) FROM pipeline_step_runs s)))`).Scan(&digest))
	return digest
}

func (k *kindRuns) post(path, body string) *httptest.ResponseRecorder {
	return k.internal(http.MethodPost, path, k.project, body)
}

// runOf reads the run an operation answered with.
func runOf(t *testing.T, rec *httptest.ResponseRecorder, status int) Run {
	t.Helper()
	return answered[Run](t, rec, status)
}

// assertRefused requires the status and the code of a refused request, and returns the error.
func assertRefused(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) *APIError {
	t.Helper()
	assert.Equal(t, status, rec.Code, rec.Body.String())
	var body ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	require.NotNil(t, body.Error, rec.Body.String())
	assert.Equal(t, code, body.Error.Code)
	return body.Error
}

// keyWith makes an API key of the project with the scopes, bound to the environment when one is given.
func (k *kindRuns) keyWith(t *testing.T, environmentID string, scopes ...string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": k.project, "name": "key-" + strings.Join(scopes, "-") + environmentID, "expires_in_days": 1, "scopes": scopes, "environment_id": environmentID,
	})
	require.NoError(t, err)
	return answered[CreateAPIKeyResponse](t, k.internal(http.MethodPost, "/v2/api-keys", k.project, string(body)), http.StatusCreated).Key
}

func (k *kindRuns) environment(t *testing.T, slug string) string {
	t.Helper()
	env := &domain.Environment{Name: slug, Slug: slug}
	require.NoError(t, k.admin.CreateEnvironment(context.Background(), testProjectScope(t, k.project), env))
	return env.ID
}
