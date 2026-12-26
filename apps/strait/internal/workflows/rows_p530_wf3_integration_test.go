//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/worker"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workflows"
)

// p530Worker is a connected worker that answers every call of a workflow run with answer, and records the calls it
// was sent. The worker is the customer code: it can save steps of its claim before it answers.
type p530Worker struct {
	mu     sync.Mutex
	calls  []*workertask.WorkflowCall
	answer func(call *workertask.WorkflowCall) *workertask.Result
}

func (w *p530Worker) WorkflowDispatch(_ context.Context, call *workertask.WorkflowCall) (*workertask.Result, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, call)
	return w.answer(call), nil
}

func (w *p530Worker) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.calls)
}

func outcomeResult(outcome string) *workertask.Result {
	return &workertask.Result{
		Status: workertask.StatusSuccess,
		Output: json.RawMessage(`{"protocol":"1.0","outcome":"` + outcome + `"}`),
	}
}

func (s *selectDB) engine(t *testing.T, workers *p530Worker) *workflows.Engine {
	t.Helper()
	cfg := workflows.EngineConfig{RunTokenKey: "a key of the p530 tests, long enough", Client: &http.Client{Transport: http.DefaultTransport}}
	if workers != nil {
		cfg.Workers = workers
	}
	engine, err := workflows.NewEngine(s.q, cfg)
	require.NoError(t, err)
	return engine
}

func (s *selectDB) scope(t *testing.T) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	return scope
}

// sleepThenWake runs the first call of a registered run, which saves the step a and opens a sleep of a day, ends
// waiting, wakes on the timer and claims the run again. It returns the run and the claim of the call after the wake.
func (s *selectDB) sleepThenWake(t *testing.T) (run string, claim int64) {
	t.Helper()
	run = s.registered(t, "")
	claim = s.claim(t, run)
	require.Equal(t, store.WorkflowSaved, s.saveStep(t, run, claim, "a").Verdict)
	answer, err := s.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
		RunID: run, ProjectID: s.project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 24 * time.Hour})},
	}, func(json.RawMessage, json.RawMessage) bool { return true })
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	s.endCall(t, run, claim, store.WorkflowCallMove{To: domain.RunStateWaiting})
	require.Equal(t, domain.RunStateWaiting, s.state(t, run))

	s.dueNow(t, run)
	s.fire(t)
	require.Equal(t, domain.RunStateQueued, s.state(t, run), "the timer woke the run")
	return run, s.claim(t, run)
}

// deadLetterRead is the row of a run that the audit reads: its end, and what the retry fields say.
type deadLetterRead struct {
	state, reason string
	attempt       int
	retryAt       *time.Time
	finished      *time.Time
	err           *string
}

func (s *selectDB) endOf(t *testing.T, run string) deadLetterRead {
	t.Helper()
	var r deadLetterRead
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT state, COALESCE(failure_reason, ''), attempt, next_retry_at, finished_at, error FROM runs WHERE id = $1`, run).
		Scan(&r.state, &r.reason, &r.attempt, &r.retryAt, &r.finished, &r.err))
	return r
}

// WFL-037: a run sleeping for a day wakes on its timer, and its first call after the wake runs code that no longer
// matches the journal: the run ends dead_letter with the reason code_changed at once, spends no attempt, schedules
// no retry, and the wait it slept on stays closed.
func TestWFL037_ASleepingRunWakesOnChangedCodeAndEndsCodeChanged(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wfl037")
	run, claim := s.sleepThenWake(t)
	require.Equal(t, store.WorkflowWaitResolved, s.waits(t, run)[0].state, "the wake closed the wait before the call")

	callRun, err := s.q.GetWorkflowCallRun(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, claim, callRun.Claim)
	move, err := s.engine(t, nil).End(t.Context(), s.scope(t), callRun, workflows.CallEnd{
		Outcome: &workflows.Outcome{Protocol: workflows.ProtocolVersion, Outcome: workflows.OutcomeCodeChanged},
	})
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateDeadLetter, move.To)

	end := s.endOf(t, run)
	assert.Equal(t, "dead_letter", end.state)
	assert.Equal(t, string(domain.FailureReasonCodeChanged), end.reason, "the reason is code_changed, not non_retryable")
	assert.Equal(t, 1, end.attempt, "a code change spends no attempt")
	assert.Nil(t, end.retryAt, "no retry is scheduled")
	assert.NotNil(t, end.finished)
	for _, wait := range s.waits(t, run) {
		assert.NotEqual(t, store.WorkflowWaitOpen, wait.state, "no wait is left open")
	}
	var timers int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM timers WHERE subject_id IN (
		SELECT id::text FROM workflow_run_waits WHERE run_id = $1) `, run).Scan(&timers))
	assert.Zero(t, timers, "no timer of the run is left")
	assert.Equal(t, store.StepStateCompleted, s.decisionOf(t, run, "pause").State, "the journal is not changed")
}

// WFL-039: the same run on a connected worker. The worker is sent the call after the wake with the journal that
// holds the finished sleep, answers code_changed, and the run ends as it does over HTTP. The worker gets no further
// call: the run is final, a second RunCall of the claim sends nothing, and a late save of the worker is refused.
func TestWFL039_AMismatchOnAWorkerEndsLikeOverHTTPAndTheWorkerIsCalledNoMore(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wfl039")
	run, claim := s.sleepThenWake(t)
	customer := &p530Worker{answer: func(*workertask.WorkflowCall) *workertask.Result { return outcomeResult(workflows.OutcomeCodeChanged) }}
	engine := s.engine(t, customer)

	move, err := engine.RunCall(t.Context(), run, claim)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	require.Equal(t, 1, customer.count(), "the worker was sent the call after the wake")
	journal := workerJournal(t, customer.calls[0])
	slices.Sort(journal)
	assert.Equal(t, []string{"a:completed", "pause:completed"}, journal, "the call carried the journal with the finished sleep")

	end := s.endOf(t, run)
	assert.Equal(t, "dead_letter", end.state)
	assert.Equal(t, string(domain.FailureReasonCodeChanged), end.reason)
	assert.Equal(t, 1, end.attempt)
	assert.Nil(t, end.retryAt)

	again, err := engine.RunCall(t.Context(), run, claim)
	require.NoError(t, err)
	assert.Equal(t, store.WorkflowCallMove{}, again, "a run that ended is not called again")
	assert.Equal(t, 1, customer.count(), "the worker gets no further step call")
	late := s.saveStep(t, run, claim, "c")
	assert.NotEqual(t, store.WorkflowSaved, late.Verdict, "a late save of the worker is refused")
	assert.Equal(t, "dead_letter", s.endOf(t, run).state)
}

func workerJournal(t *testing.T, call *workertask.WorkflowCall) []string {
	t.Helper()
	var message workerv1.WorkflowCall
	require.NoError(t, proto.Unmarshal(call.Call, &message))
	out := make([]string, 0, len(message.GetJournal()))
	for _, row := range message.GetJournal() {
		out = append(out, row.GetName()+":"+row.GetState())
	}
	return out
}

// WFL-041: a replay of a dead letter on the same version is a new run that really runs the same code and fails the
// same way: it ends dead_letter with the same reason and error, as a new linked run with the same input, and the
// original run is not changed by it.
func TestWFL041_AReplayOnTheSameVersionRunsAndFailsTheSameWay(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wfl041")
	// The code of the worker throws an undeclared error in the step charge, whatever the run.
	customer := &p530Worker{}
	customer.answer = func(call *workertask.WorkflowCall) *workertask.Result {
		key := domain.StepKey("", "charge", 0)
		answers, err := s.q.SaveWorkflowSteps(context.Background(), []store.WorkflowSave{{
			RunID: call.Run.ID, ProjectID: s.project, Attempt: call.Run.Attempt, Claim: call.Run.ClaimGeneration, Met: -1, MaxSteps: 1000,
			Steps: []store.WorkflowStepWrite{{
				Key: key, Name: "charge", Type: "run", State: "failed", Attempt: 1,
				Error: json.RawMessage(`{"type":"Boom","message":"the card service is down"}`),
			}},
		}})
		if err != nil || len(answers) != 1 || answers[0].Verdict != store.WorkflowSaved {
			return &workertask.Result{Status: "failed", Error: "the save of the worker failed"}
		}
		return &workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(
			`{"protocol":"1.0","outcome":"failed","met":0,"step":"` + workflows.KeyText(key) + `","error":{"type":"Boom","message":"the card service is down"}}`)}
	}
	engine := s.engine(t, customer)

	run := s.registered(t, "")
	_, err := s.pool.Exec(t.Context(), `UPDATE runs SET max_attempts = 1 WHERE id = $1`, run)
	require.NoError(t, err)
	move, err := engine.RunCall(t.Context(), run, s.claim(t, run))
	require.NoError(t, err)
	require.Equal(t, domain.RunStateDeadLetter, move.To)
	original := s.endOf(t, run)
	require.Equal(t, string(domain.FailureReasonJobError), original.reason)

	var created int
	create := func(ctx context.Context, tx store.DBTX, source store.WorkflowReplaySource) (string, error) {
		created++
		id := uuid.Must(uuid.NewV7()).String()
		_, err := tx.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload, priority, tags,
				replay_of_run_id, triggered_by, attempt, max_attempts, queue_name, idempotency_key)
			VALUES ($1, $2, 'workflow', 'queued', 'worker', $3, $4, $5, $6, $7, $8, 'replay', 1, 1, 'default', $9)`,
			id, source.ProjectID, source.WorkflowID, source.VersionID, []byte(source.Payload), source.Priority,
			[]byte(source.Tags), source.RunID, id)
		return id, err
	}
	replays, err := workflows.NewReplays(s.q, create)
	require.NoError(t, err)
	replay, err := replays.Replay(t.Context(), s.scope(t), run, nil)
	require.NoError(t, err)
	require.True(t, replay.Created)
	assert.Equal(t, 1, created)

	var linked, version, originalVersion string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT replay_of_run_id::text, version_id::text FROM runs WHERE id = $1`, replay.RunID).Scan(&linked, &version))
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT version_id::text FROM runs WHERE id = $1`, run).Scan(&originalVersion))
	assert.Equal(t, run, linked)
	assert.Equal(t, originalVersion, version, "the replay is on the same version")

	moved, err := engine.RunCall(t.Context(), replay.RunID, s.claim(t, replay.RunID))
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateDeadLetter, moved.To, "the replay really ran and failed: %+v %+v", moved, s.endOf(t, replay.RunID))
	replayed := s.endOf(t, replay.RunID)
	assert.Equal(t, original.state, replayed.state)
	assert.Equal(t, original.reason, replayed.reason, "it fails for the same reason")
	require.NotNil(t, original.err)
	require.NotNil(t, replayed.err)
	assert.Equal(t, *original.err, *replayed.err, "with the same error")
	assert.Equal(t, 2, customer.count(), "the worker was called once for the run and once for the replay")

	assert.Equal(t, original, s.endOf(t, run), "the original run is not changed by the replay")
}

// WFL-086: an event payload at the limit of an event (5 MiB, what the API takes) is saved inline as the result of
// the wait: no object is written, the row holds no reference, and the payload is what the event carried.
func TestWFL086_AnEventPayloadAtTheEventLimitIsSavedInline(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wfl086")
	run, saved := s.opened(t, eventStep("shipped", "order.shipped:86", time.Hour, nil))
	require.Equal(t, store.StepStateWaiting, saved.State)

	const eventLimit = 5 * 1024 * 1024
	payload := `{"data":"` + strings.Repeat("x", eventLimit-len(`{"data":""}`)) + `"}`
	require.Len(t, payload, eventLimit)
	s.sendEvent(t, "order.shipped:86", payload)
	s.fire(t)

	row := s.decisionOf(t, run, "shipped")
	assert.Equal(t, store.StepStateCompleted, row.State)
	var saved2 struct {
		Data string `json:"data"`
	}
	require.NoError(t, json.Unmarshal(row.Result, &saved2))
	assert.Len(t, saved2.Data, eventLimit-len(`{"data":""}`), "the payload is saved whole")
	var refs int
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM workflow_run_steps WHERE run_id = $1 AND result_ref IS NOT NULL`, run).Scan(&refs))
	assert.Zero(t, refs, "no reference: an event payload is never written to object storage")
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateQueued), state)
}

// WFL-135: a branch canceled by failFast has no state of its own: its open wait row is failed with the error type
// strait.branch_canceled, which never retries (WFL-Q16, recommended option). No other step state is used.
func TestWFL135_ABranchCanceledByFailFastIsFailedWithABranchCanceledErrorThatNeverRetries(t *testing.T) {
	b := newBranchDB(t)
	run := b.run(t)
	branch := b.wait(t, run, "pages:0:1", "nap", "sleep")
	saved := b.save(t, run, decision("all", "pages", store.StepStateFailed, "3", "", `{"message":"boom"}`))
	require.True(t, saved[0].Fresh)

	row := b.rows(t, run)[branch]
	assert.Equal(t, store.StepStateFailed, row.State, "no canceled state: the row is failed")
	var stored struct {
		Type  string `json:"type"`
		Retry *bool  `json:"retry"`
	}
	require.NoError(t, json.Unmarshal(row.Error, &stored))
	assert.Equal(t, "strait.branch_canceled", stored.Type)
	require.NotNil(t, stored.Retry)
	assert.False(t, *stored.Retry, "a canceled branch is never retried")
	for _, state := range []string{store.StepStateRunning, store.StepStateWaiting, store.StepStateCompleted, store.StepStateFailed} {
		assert.NotEqual(t, "canceled", state)
	}
}

// WFL-092: the parent is canceled while the child runs. The parent is canceled at once, the cancel-children timer
// cancels the child, and the heartbeat of the worker that runs the child finds it canceled at its next beat and
// stops the call of the child. The stop is the cancel of the dispatch, which sends the worker its cancel message
// (the dispatch half is TestIntegration_WorkerPlane_CancelReachesWorker, RUNS-152: a package that the workflows
// tests cannot import).
func TestWFL092_TheWorkerOfACanceledChildIsToldByItsHeartbeat(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wfl092-worker")
	run, _ := s.opened(t, s.invokeStep("child"))
	s.fire(t)
	var child string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT child_run_id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&child))

	// The child is claimed by a worker and its call is in flight: the heartbeat of the worker watches it.
	_, err := s.pool.Exec(t.Context(), `UPDATE runs SET state = 'running', started_at = now() WHERE id = $1`, child)
	require.NoError(t, err)
	beats := worker.NewHeartbeatManager(s.q, 20*time.Millisecond)
	beats.RegisterClaim(child, 1)
	stopped := make(chan struct{})
	beats.StopWhenCanceled(child, 1, func() { close(stopped) })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		beats.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case <-stopped:
		require.FailNow(t, "the call was stopped while the child was not canceled")
	case <-time.After(150 * time.Millisecond):
	}

	s.endRun(t, run, domain.RunStateWaiting, domain.RunStateCanceled)
	assert.Equal(t, domain.RunStateCanceled, s.state(t, run), "the parent is canceled at once")
	cancels := workflows.NewChildCancels(s.q, nil)
	for {
		taken, err := cancels.FireTaken(t.Context(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, cancels.TimerKinds(), 100)
		})
		require.NoError(t, err)
		if len(taken) == 0 {
			break
		}
	}
	assert.Equal(t, domain.RunStateCanceled, s.state(t, child), "the child is canceled with its parent")
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the heartbeat of the worker did not stop the call of the canceled child")
	}
}
