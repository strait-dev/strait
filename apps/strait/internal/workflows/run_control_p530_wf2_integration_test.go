//go:build integration

package workflows_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/workflows"
)

// Rows WFL-100, WFL-103, WFL-161 and WFL-162 of coverage/workflows.md: the run controls and the run timeout, on a
// database, through the controls and the timers of the server.

// registered writes a workflow, its version and one queued run of it, with its parent when parent is set.
func (s *selectDB) registered(t *testing.T, parent string) string {
	t.Helper()
	workflowID, versionID, runID := uuid.NewString(), uuid.NewString(), uuid.Must(uuid.NewV7()).String()
	_, err := s.pool.Exec(t.Context(), `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`,
		workflowID, s.project, "wf-"+workflowID)
	require.NoError(t, err)
	_, err = s.pool.Exec(t.Context(), `
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0')`,
		versionID, s.project, workflowID)
	require.NoError(t, err)
	_, err = s.pool.Exec(t.Context(), `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflowID, versionID)
	require.NoError(t, err)
	_, err = s.pool.Exec(t.Context(), `
		INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
			dispatch_mode, payload, idempotency_key, triggered_by, parent_run_id)
		VALUES ($1::uuid, $2, 'workflow', $3, $4, 'queued', 1, 3, 'default', 'worker', '{"order":1}',
			'idem-' || $1::uuid::text, 'manual', NULLIF($5, '')::uuid)`,
		runID, s.project, workflowID, versionID, parent)
	require.NoError(t, err)
	return runID
}

// claim makes the run running on a new claim, with its attempt open for an hour of lease, as a queue would.
func (s *selectDB) claim(t *testing.T, run string) int64 {
	t.Helper()
	var claim int64
	require.NoError(t, s.pool.QueryRow(t.Context(), `
		UPDATE runs SET state = 'running', ready_generation = ready_generation + 1, started_at = now()
		WHERE id = $1 RETURNING ready_generation`, run).Scan(&claim))
	_, err := s.pool.Exec(t.Context(), `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, $3, interval '1 hour', now())
		ON CONFLICT (run_id, attempt_number) DO UPDATE SET claim_generation = EXCLUDED.claim_generation,
			outcome = NULL, finished_at = NULL, heartbeat_at = now(), pause_requested = false`, run, s.project, claim)
	require.NoError(t, err)
	return claim
}

func (s *selectDB) saveStep(t *testing.T, run string, claim int64, name string) store.WorkflowSaveAnswer {
	t.Helper()
	answers, err := s.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{{
		RunID: run, ProjectID: s.project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{{
			Key: domain.StepKey("", name, 0), Name: name, Type: "run", State: "completed", Attempt: 1,
		}},
	}})
	require.NoError(t, err)
	require.Len(t, answers, 1)
	return answers[0]
}

func (s *selectDB) endCall(t *testing.T, run string, claim int64, move store.WorkflowCallMove) {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	_, err = s.q.EndWorkflowCall(t.Context(), scope, store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim},
		func(store.WorkflowCallState) store.WorkflowCallMove { return move })
	require.NoError(t, err)
}

func (s *selectDB) state(t *testing.T, run string) domain.RunStateName {
	t.Helper()
	var state string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, run).Scan(&state))
	return domain.RunStateName(state)
}

func (s *selectDB) openAttempts(t *testing.T, run string) int {
	t.Helper()
	var open int
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, run).Scan(&open))
	return open
}

// WFL-100: a paused run that is resumed goes to the queue, is claimed again, and its next call finds the steps it
// saved before the pause: the saved step is not saved again and the next step goes after it.
func TestRunControl_WFL100_AResumedRunIsQueuedThenRunningAndContinuesFromItsJournal(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf100")
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	var announced []*domain.JobRun
	controls := workflows.NewControls(s.q, store.WorkflowAnnounceFunc(func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
		announced = append(announced, runs...)
		return nil
	}))

	run := s.registered(t, "")
	first := s.claim(t, run)
	require.Equal(t, store.WorkflowSaved, s.saveStep(t, run, first, "charge").Verdict)

	paused, err := controls.Pause(t.Context(), scope, run)
	require.NoError(t, err)
	require.True(t, paused.PauseRequested)
	s.endCall(t, run, first, store.WorkflowCallMove{To: domain.RunStatePaused})
	require.Equal(t, domain.RunStatePaused, s.state(t, run))

	resumed, err := controls.Resume(t.Context(), scope, run)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, resumed.To)
	require.Len(t, announced, 1, "the run is announced for a claim")
	assert.Equal(t, run, announced[0].ID)
	require.Equal(t, domain.RunStateQueued, s.state(t, run))

	second := s.claim(t, run)
	assert.Greater(t, second, first, "a new claim")
	require.Equal(t, domain.RunStateRunning, s.state(t, run))
	page, err := s.q.ReadWorkflowJournal(t.Context(), scope, run, uuid.Nil, 1<<20)
	require.NoError(t, err)
	require.Len(t, page.Rows, 1, "the call finds the journal as it was saved")
	assert.Equal(t, "charge", page.Rows[0].Name)
	assert.Equal(t, store.StepStateCompleted, page.Rows[0].State)

	again := s.saveStep(t, run, second, "charge")
	require.Equal(t, store.WorkflowSaved, again.Verdict)
	assert.False(t, again.Steps[0].Fresh, "a step that is in the journal is not saved again")
	next := s.saveStep(t, run, second, "ship")
	require.Equal(t, store.WorkflowSaved, next.Verdict)
	assert.True(t, next.Steps[0].Fresh, "the run goes on with the next step")
	s.endCall(t, run, second, store.WorkflowCallMove{To: domain.RunStateCompleted})
	assert.Equal(t, domain.RunStateCompleted, s.state(t, run))
	page, err = s.q.ReadWorkflowJournal(t.Context(), scope, run, uuid.Nil, 1<<20)
	require.NoError(t, err)
	assert.Len(t, page.Rows, 2)
}

// fireDeadline makes the run timeout of the run due and fires it with the timer driver of the server.
func (s *selectDB) fireDeadline(t *testing.T, run string) {
	t.Helper()
	_, err := s.pool.Exec(t.Context(), `
		WITH r AS (UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1
			RETURNING id, project_id, environment_id, deadline_at)
		INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
		SELECT 'run_deadline', id::text, project_id, environment_id, deadline_at FROM r`, run)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	driver := pipelines.NewTimerDriver(s.q, pipelines.NewStepCallback(s.q, nil, logger), "", logger,
		workflows.NewWaitTimers(s.q, nil, logger))
	fired, err := driver.FireDue(t.Context())
	require.NoError(t, err)
	require.GreaterOrEqual(t, fired, 1, "the run_deadline timer fires")
	_, err = driver.FireDue(t.Context())
	require.NoError(t, err)
}

// WFL-103: the deadline sweep ends a run whose call is under way: timed_out, the attempt of the call closed in the
// same move, and the call's late save refused. The cut of the call itself is TestEngineRunCall_WFL103.
func TestRunTimeout_WFL103_TheDeadlineEndsARunDuringAStepCall(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf103")
	run := s.run(t)
	require.Equal(t, 1, s.openAttempts(t, run))

	s.fireDeadline(t, run)

	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateTimedOut), state)
	assert.Zero(t, s.openAttempts(t, run), "the end closes the attempt of the call")
	late := s.saveStep(t, run, 1, "charge")
	assert.NotEqual(t, store.WorkflowSaved, late.Verdict, "the call under way saves nothing after the end")
}

// WFL-161: a run that waits on a sleep passes its deadline: it ends timed_out and the wait row is closed.
func TestRunTimeout_WFL161_TheDeadlineEndsAWaitingRunAndClosesItsWait(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf161")
	run := s.run(t)
	saved := s.open(t, run, 0, store.WorkflowWaitStep{
		Key: domain.StepKey("", "nap", 0), Name: "nap", Type: string(domain.StepTypeSleep),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitSleep, Sleep: 48 * time.Hour}},
	})
	require.Equal(t, store.StepStateWaiting, saved.State)
	s.waitOn(t, run)
	require.Equal(t, domain.RunStateWaiting, s.state(t, run))
	var open int
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM workflow_run_waits WHERE run_id = $1 AND state = $2`, run, store.WorkflowWaitOpen).Scan(&open))
	require.Equal(t, 1, open)

	s.fireDeadline(t, run)
	s.fire(t)

	assert.Equal(t, domain.RunStateTimedOut, s.state(t, run))
	var states []string
	rows, err := s.pool.Query(t.Context(), `SELECT state FROM workflow_run_waits WHERE run_id = $1`, run)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var state string
		require.NoError(t, rows.Scan(&state))
		states = append(states, state)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []string{store.WorkflowWaitCanceled}, states, "the wait row is closed")
	assert.Zero(t, s.openAttempts(t, run))
}

// WFL-162: the cancel of a parent with two children running ends both at once and the call of each hears it.
func TestRunControl_WFL162_ACancelOfAParentCancelsBothChildrenAndTheirCallsHearIt(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf162")
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	parent := s.registered(t, "")
	s.claim(t, parent)
	children := make([]string, 2)
	claims := make([]int64, 2)
	for i := range children {
		children[i] = s.registered(t, parent)
		claims[i] = s.claim(t, children[i])
	}

	control, err := workflows.NewControls(s.q, nil).Cancel(t.Context(), scope, parent, "stop")
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateCanceled, s.state(t, parent))
	assert.EqualValues(t, 2, control.Children)
	for i, child := range children {
		assert.Equal(t, domain.RunStateCanceled, s.state(t, child), "child %d", i)
		assert.Zero(t, s.openAttempts(t, child), "the attempt of child %d is closed", i)
		late := s.saveStep(t, child, claims[i], "charge")
		assert.Equal(t, store.WorkflowRunEnded, late.Verdict, "the call of child %d hears run_ended at its next save", i)
	}
}

// WFL-101: a run canceled while its step call is in flight is canceled at once, and the late result of the call is
// refused over HTTP with 410 run_ended, with no step row written. The call hears the cancel at its next save: the
// save is the one message a call gets.
func TestRunControl_WFL101_ACancelWhileAStepIsInFlightRefusesItsLateResult(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf101")
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	run := s.registered(t, "")
	claim := s.claim(t, run)

	control, err := workflows.NewControls(s.q, nil).Cancel(t.Context(), scope, run, "stop it")
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateRunning, control.From)
	assert.Equal(t, domain.RunStateCanceled, s.state(t, run), "canceled at once")
	assert.Zero(t, s.openAttempts(t, run))

	const tokenKey = "p530-wf101-key"
	routes := workflows.NewStepRoutes(workflows.NewSaver(s.q), tokenKey)
	router := chi.NewRouter()
	router.Post("/sdk/v1/runs/{runID}/steps", routes.Save)
	now := time.Now()
	token, err := workflows.SignCallToken(tokenKey, workflows.CallToken{
		RunTokenClaims: straitcryptoClaims(run, claim), ProjectID: s.project, EnvironmentID: "",
	}, now, now.Add(time.Minute))
	require.NoError(t, err)
	body := `{"met":0,"steps":[{"name":"charge","type":"run","state":"completed","result":{"id":1}}]}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/"+run+"/steps", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusGone, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), `"`+workflows.CodeRunEnded+`"`)
	var steps int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&steps))
	assert.Zero(t, steps, "nothing is recorded: no step row is written")
}

func straitcryptoClaims(run string, claim int64) straitcrypto.RunTokenClaims {
	return straitcrypto.RunTokenClaims{Subject: run, Attempt: 1, Claim: claim}
}
