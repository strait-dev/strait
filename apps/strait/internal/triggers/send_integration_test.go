//go:build integration

package triggers_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/triggers"
	"strait/internal/webhook"
	"strait/internal/workflows"
)

var sharedDB = sync.OnceValues(func() (*testutil.TestDB, error) {
	return testutil.SetupSharedTestDB(context.Background(), "../../migrations", "triggers")
})

type sendEnv struct {
	db      *testutil.TestDB
	q       *store.Queries
	queue   *queue.PgQueQueue
	engine  *pipelines.PipelineEngine
	flows   *workflows.Service
	job     *domain.Job
	scope   store.ProjectScope
	config  triggers.Config
	service *triggers.Service
}

func newSendEnv(t *testing.T) *sendEnv {
	t.Helper()
	ctx := t.Context()
	db, err := sharedDB()
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	e := &sendEnv{db: db, q: store.NewWithContextRouting(db.Pool)}
	e.q.SetSecretEncryptionKey("triggers-test-encryption-key-of-32-bytes")
	e.queue = queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{ConsumerName: "triggers-" + uuid.NewString()})
	e.engine = pipelines.NewPipelineEngine(e.q, e.queue, logger)
	e.flows, err = workflows.New(workflows.Config{Store: e.q, CheckURL: func(context.Context, string) error { return nil }})
	require.NoError(t, err)

	project := uuid.Must(uuid.NewV7()).String()
	_, err = db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, project, "triggers "+project)
	require.NoError(t, err)
	e.scope, err = store.NewProjectScope(project)
	require.NoError(t, err)
	e.job = testutil.MustCreateJob(t, ctx, e.q, &testutil.JobOpts{ProjectID: &project})

	e.config = triggers.Config{
		Store: e.q, Match: eventfilter.Eval,
		Signatures: triggers.Signatures{
			Decrypt:  func(b []byte) ([]byte, error) { return b, nil },
			Validate: webhook.ValidateSignatureForReplay,
		},
		Starters: map[string]triggers.Starter{
			"job": &triggers.Jobs{
				Store: e.q, Triggerer: runs.NewTriggerer(e.q, e.queue), Admission: runs.Admission{Store: e.q, Queue: e.queue},
				Quotas: func(context.Context, string) (*store.ProjectQuota, error) { return nil, nil },
			},
			"pipeline": &triggers.Pipelines{Store: e.q, Engine: e.engine},
			"workflow": triggers.StarterFunc(func(ctx context.Context, _ store.DBTX, s triggers.Start) (triggers.Started, error) {
				run, fresh, err := e.flows.Trigger(ctx, s.Scope, &workflows.TriggerRequest{
					WorkflowID: s.TargetID, Payload: s.Payload, IdempotencyKey: s.Key, TriggeredBy: domain.TriggerEvent, CreatedBy: s.CreatedBy,
				})
				if err != nil {
					return triggers.Started{}, err
				}
				return triggers.Started{RunID: run.ID, Existing: !fresh}, nil
			}),
		},
	}
	e.rebuild(t)
	return e
}

func (e *sendEnv) rebuild(t *testing.T) {
	t.Helper()
	var err error
	e.service, err = triggers.NewService(e.config)
	require.NoError(t, err)
}

// source makes an event source with one event trigger for each target, given as type and id.
func (e *sendEnv) source(t *testing.T, targets ...[2]string) *domain.EventSource {
	t.Helper()
	src := &domain.EventSource{ProjectID: e.scope.ProjectID(), Name: "src-" + uuid.NewString(), Enabled: true}
	require.NoError(t, e.q.CreateEventSource(t.Context(), src))
	for _, target := range targets {
		require.NoError(t, e.q.CreateEventSubscription(t.Context(), &domain.EventSubscription{
			SourceID: src.ID, TargetType: target[0], TargetID: target[1], Enabled: true,
		}))
	}
	return src
}

func (e *sendEnv) pipeline(t *testing.T) string {
	t.Helper()
	project := e.scope.ProjectID()
	p := testutil.MustCreatePipeline(t, t.Context(), e.q, &testutil.PipelineOpts{ProjectID: &project})
	testutil.MustCreatePipelineStep(t, t.Context(), e.q, p.ID, &testutil.PipelineStepOpts{JobID: &e.job.ID})
	return p.ID
}

func (e *sendEnv) workflow(t *testing.T) string {
	t.Helper()
	reply, err := e.flows.Register(t.Context(), e.scope, &workflows.RegisterRequest{
		Protocol: domain.WorkflowProtocolVersion, CodeVersion: "v1", URL: "https://shop.example.com/api/strait",
		SigningSecret: "a-signing-secret-of-at-least-32-bytes", Workflows: []domain.WorkflowDefinitionInput{{Slug: "order"}},
	})
	require.NoError(t, err)
	return reply.Workflows[0].WorkflowID
}

// wait opens a wait of a waiting run on the key and returns the run.
func (e *sendEnv) wait(t *testing.T, key string) string {
	t.Helper()
	status := domain.RunStateWaiting
	run := testutil.MustCreateRun(t, t.Context(), e.q, e.job, &testutil.RunOpts{Status: &status})
	require.NoError(t, e.q.CreateEventTrigger(t.Context(), &domain.EventTrigger{
		ID: domain.NewIDString(), EventKey: key, ProjectID: e.scope.ProjectID(), SourceType: domain.EventSourceJobRun, JobRunID: run.ID,
		Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 300, RequestedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour),
		TriggerType: domain.TriggerTypeEvent,
	}))
	return run.ID
}

func (e *sendEnv) send(t *testing.T, req triggers.SendRequest) *triggers.SendResult {
	t.Helper()
	got, err := e.service.Send(t.Context(), e.scope, &req)
	require.NoError(t, err)
	return got
}

func (e *sendEnv) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, e.db.Pool.QueryRow(t.Context(), query, args...).Scan(&n))
	return n
}

// started counts the runs events started in the project.
func (e *sendEnv) started(t *testing.T) int {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND triggered_by = 'event'`, e.scope.ProjectID())
}

func (e *sendEnv) events(t *testing.T) int {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM events WHERE project_id = $1`, e.scope.ProjectID())
}

// deliver fires the timers of the events of the project until none is due, as the timer leader does.
func (e *sendEnv) deliver(t *testing.T) {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	driver := pipelines.NewTimerDriver(e.q, pipelines.NewStepCallback(e.q, e.engine, logger), "", logger)
	for range 50 {
		if e.count(t, `SELECT count(*) FROM timers WHERE project_id = $1 AND kind IN ('event_delivery', 'event_match') AND fire_at <= now()`,
			e.scope.ProjectID()) == 0 {
			return
		}
		_, err := driver.FireDue(t.Context())
		require.NoError(t, err)
	}
	t.Fatal("the events are still not delivered")
}

func (e *sendEnv) state(t *testing.T, runID string) string {
	t.Helper()
	var state string
	require.NoError(t, e.db.Pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
	return state
}

func TestSend_REST584_OneEventStartsRunsOfEveryKindAndWakesTheWait(t *testing.T) {
	e := newSendEnv(t)
	src := e.source(t, [2]string{"job", e.job.ID}, [2]string{"pipeline", e.pipeline(t)}, [2]string{"workflow", e.workflow(t)})
	waiting := e.wait(t, "order-42")
	req := triggers.SendRequest{Source: src.Name, Key: "order-42", Payload: json.RawMessage(`{"paid":true}`), DedupeKey: "evt-9"}

	first := e.send(t, req)

	assert.Equal(t, 3, first.Started)
	assert.Equal(t, int64(1), first.Wakes.Sent)
	assert.False(t, first.Duplicate)
	require.Len(t, first.Outcomes, 4)
	assert.Equal(t, string(domain.RunStateWaiting), e.state(t, waiting), "the wait is woken after the answer")

	second := e.send(t, req)
	assert.True(t, second.Duplicate)
	assert.Equal(t, first.EventID, second.EventID)
	assert.Zero(t, second.Started)
	assert.Zero(t, second.Wakes.Sent)
	assert.Equal(t, first.Outcomes, second.Outcomes, "a repeat answers what the event did")
	assert.Equal(t, 1, e.events(t))
	assert.Equal(t, 3, e.started(t))

	e.deliver(t)
	assert.Equal(t, string(domain.RunStateQueued), e.state(t, waiting))
}

func TestSend_REST584_AKeyAloneWakesOnceForOneDedupeKey(t *testing.T) {
	e := newSendEnv(t)
	waiting := e.wait(t, "order-1")
	req := triggers.SendRequest{Key: "order-1", Payload: json.RawMessage(`{}`), DedupeKey: "evt-1"}
	first, second := e.send(t, req), e.send(t, req)
	assert.Equal(t, first.EventID, second.EventID)
	assert.True(t, second.Duplicate)
	assert.Equal(t, 1, e.events(t))
	e.deliver(t)
	assert.Equal(t, string(domain.RunStateQueued), e.state(t, waiting))

	// The key of a source and the key of the project itself are not the same key.
	src := e.source(t, [2]string{"job", e.job.ID})
	assert.False(t, e.send(t, triggers.SendRequest{Source: src.Name, DedupeKey: "evt-1"}).Duplicate)

	// Without a dedupe key each send is an event.
	plain := triggers.SendRequest{Key: "order-2"}
	one, two := e.send(t, plain), e.send(t, plain)
	assert.NotEqual(t, one.EventID, two.EventID)
}

// A server that dies before the commit leaves nothing, and one that dies after it leaves everything: the sender, who
// has no answer in either case, sends the same again and the event has done its work once.
func TestSend_REST584_ACrashLosesNoStartAndNoWake(t *testing.T) {
	for name, commits := range map[string]bool{"before the commit": false, "after the commit": true} {
		t.Run(name, func(t *testing.T) {
			e := newSendEnv(t)
			src := e.source(t, [2]string{"job", e.job.ID}, [2]string{"pipeline", e.pipeline(t)}, [2]string{"workflow", e.workflow(t)})
			waiting := e.wait(t, "order-7")
			req := triggers.SendRequest{Source: src.Name, Key: "order-7", Payload: json.RawMessage(`{}`), DedupeKey: "evt-7"}
			died := errors.New("the server died")
			err := e.q.WithTx(t.Context(), func(ctx context.Context, _ store.DBTX) error {
				_, err := e.service.Send(ctx, e.scope, &req)
				if err == nil && !commits {
					return died
				}
				return err
			})
			if commits {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, died)
				assert.Zero(t, e.events(t)+e.started(t))
				assert.Zero(t, e.count(t, `SELECT count(*) FROM timers WHERE project_id = $1 AND kind = 'event_delivery'`, e.scope.ProjectID()))
			}

			again := e.send(t, req)
			assert.Equal(t, commits, again.Duplicate)
			e.deliver(t)
			assert.Equal(t, 1, e.events(t))
			assert.Equal(t, 3, e.started(t))
			assert.Equal(t, string(domain.RunStateQueued), e.state(t, waiting))
		})
	}
}

func TestSend_REST584_ARepeatStartsOnlyWhatFailed(t *testing.T) {
	e := newSendEnv(t)
	src := e.source(t, [2]string{"job", e.job.ID}, [2]string{"pipeline", e.pipeline(t)}, [2]string{"pipeline", uuid.NewString()})
	working := e.config.Starters["pipeline"]
	e.config.Starters["pipeline"] = triggers.StarterFunc(func(ctx context.Context, tx store.DBTX, s triggers.Start) (triggers.Started, error) {
		if _, err := working.Start(ctx, tx, s); err != nil {
			return triggers.Started{}, err
		}
		return triggers.Started{}, errors.New("the engine failed after it wrote the run")
	})
	e.rebuild(t)
	req := triggers.SendRequest{Source: src.Name, Payload: json.RawMessage(`{}`), DedupeKey: "evt-3"}

	first := e.send(t, req)
	assert.Equal(t, 1, first.Started)
	assert.Equal(t, 1, first.Failed)
	assert.True(t, first.Retry)
	assert.Equal(t, 1, e.started(t), "the run of the failed target is gone, the other one is kept")
	assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND payload::text LIKE '%target_not_found%'`,
		e.scope.ProjectID()), "a target that is gone is announced once")

	e.config.Starters["pipeline"] = working
	e.rebuild(t)
	second := e.send(t, req)
	assert.True(t, second.Duplicate)
	assert.Equal(t, 1, second.Started)
	assert.Zero(t, second.Failed)
	assert.Equal(t, 2, e.started(t))
	assert.Zero(t, e.send(t, req).Started)
}

func TestSend_REST584_ASignatureIsTakenOnce(t *testing.T) {
	e := newSendEnv(t)
	src := e.source(t, [2]string{"job", e.job.ID})
	_, err := e.db.Pool.Exec(t.Context(), `UPDATE event_sources SET signature_header = 'X-Sig', signature_algorithm = 'hmac-sha256',
		signature_secret_enc = 'secret' WHERE id = $1`, src.ID)
	require.NoError(t, err)
	e.config.Signatures.Validate = func(_, _ string, _ []byte, header string) (string, error) { return header, nil }
	e.rebuild(t)
	req := triggers.SendRequest{Source: src.Name, Payload: json.RawMessage(`{}`), Header: func(string) string { return "signed" }}

	assert.Equal(t, 1, e.send(t, req).Started)
	_, err = e.service.Send(t.Context(), e.scope, &req)
	require.ErrorIs(t, err, triggers.ErrSignatureReplayed)
	assert.Equal(t, 1, e.started(t))
}

func TestSend_REST584_ASenderOfOneEnvironmentStartsNothingOutsideIt(t *testing.T) {
	e := newSendEnv(t)
	src := e.source(t, [2]string{"job", e.job.ID}, [2]string{"pipeline", e.pipeline(t)})
	got := e.send(t, triggers.SendRequest{Source: src.Name, Payload: json.RawMessage(`{}`), Sender: triggers.Sender{
		EnvironmentID: uuid.NewString(),
		Reaches:       func(_ context.Context, targetType, _ string) (bool, error) { return targetType == "job", nil },
	}})
	assert.Equal(t, 1, got.Started)
	require.Len(t, got.Outcomes, 1)
	assert.Equal(t, "job", got.Outcomes[0].TargetType)
	require.Len(t, got.Refused, 1)
	assert.Equal(t, "pipeline", got.Refused[0].TargetType)
	assert.Equal(t, 1, e.started(t))
}

func TestSend_REST584_WhatAProjectRefuses(t *testing.T) {
	e := newSendEnv(t)
	src := e.source(t, [2]string{"job", e.job.ID})

	_, err := e.service.Send(t.Context(), e.scope, &triggers.SendRequest{Source: "nothing"})
	require.ErrorIs(t, err, triggers.ErrSourceNotFound)

	full := errors.New("the project keeps no more events")
	e.config.Admit = func(context.Context, store.DBTX, string) error { return full }
	e.rebuild(t)
	for _, req := range []triggers.SendRequest{{Source: src.Name}, {Key: "a"}, {KeyPrefix: "a"}} {
		_, err := e.service.Send(t.Context(), e.scope, &req)
		require.ErrorIs(t, err, full)
	}
	assert.Zero(t, e.events(t))

	e.config.Admit = nil
	e.config.AcceptsRuns = func(context.Context, store.ProjectScope) (bool, error) { return false, nil }
	e.rebuild(t)
	got := e.send(t, triggers.SendRequest{Source: src.Name})
	require.Len(t, got.Outcomes, 1)
	assert.Equal(t, "project_not_accepting_runs", got.Outcomes[0].Reason)
	assert.Zero(t, e.started(t))
}

// More keys than one page holds, and an answer lost on every page: each wait gets one event.
func TestSend_REST585_PagesReachEachWaitOnce(t *testing.T) {
	e := newSendEnv(t)
	const waits = 1200
	_, err := e.db.Pool.Exec(t.Context(), `
		INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, timeout_secs, requested_at, expires_at, trigger_type)
		SELECT uuidv7()::text, 'order-' || lpad(n::text, 5, '0'), $1, 'job_run', $2, 'waiting', 300, now(), now() + interval '1 hour', 'event'
		FROM generate_series(1, $3) n`, e.scope.ProjectID(), e.wait(t, "other"), waits)
	require.NoError(t, err)
	src := e.source(t, [2]string{"job", e.job.ID})

	req := triggers.SendRequest{Source: src.Name, KeyPrefix: "order-", Payload: json.RawMessage(`{}`), DedupeKey: "evt-p"}
	var sent int64
	pages := 0
	for more := true; more; pages++ {
		require.Less(t, pages, 5)
		got := e.send(t, req)
		repeat := e.send(t, req)
		assert.True(t, repeat.Duplicate)
		assert.Zero(t, repeat.Wakes.Sent)
		assert.Equal(t, got.Wakes.More, repeat.Wakes.More)
		assert.Equal(t, got.Wakes.Next, repeat.Wakes.Next, "a repeat answers where the next page starts")
		sent += got.Wakes.Sent
		req.Source, req.After, more = "", got.Wakes.Next, got.Wakes.More
	}
	assert.Equal(t, 2, pages)
	assert.Equal(t, int64(waits), sent)
	assert.Equal(t, 1, e.started(t), "only the first page starts runs")
	assert.Equal(t, waits, e.count(t, `SELECT count(DISTINCT event_key) FROM events WHERE project_id = $1 AND event_key LIKE 'order-%'`, e.scope.ProjectID()))
	assert.Equal(t, waits, e.count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND event_key LIKE 'order-%'`, e.scope.ProjectID()))
	assert.Equal(t, waits, e.count(t, `SELECT count(*) FROM timers WHERE project_id = $1 AND kind = 'event_delivery'`, e.scope.ProjectID()))

	t.Run("without a dedupe key only the events of the keys are stored", func(t *testing.T) {
		e := newSendEnv(t)
		e.wait(t, "a-1")
		got := e.send(t, triggers.SendRequest{KeyPrefix: "a-"})
		assert.Empty(t, got.EventID)
		assert.Equal(t, triggers.Wakes{Sent: 1}, got.Wakes)
		assert.Equal(t, 1, e.events(t))
	})
}

// environments makes two environments with a job in each.
func (e *sendEnv) environments(t *testing.T) (production, staging string, jobOf map[string]string) {
	t.Helper()
	project := e.scope.ProjectID()
	jobOf = map[string]string{}
	ids := make([]string, 0, 2)
	for _, slug := range []string{"sales", "trial"} {
		env := &domain.Environment{ProjectID: project, Name: slug, Slug: slug}
		require.NoError(t, e.q.CreateEnvironment(t.Context(), e.scope, env))
		job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &project})
		job.EnvironmentID = env.ID
		require.NoError(t, e.q.CreateJob(t.Context(), job))
		jobOf[env.ID] = job.ID
		ids = append(ids, env.ID)
	}
	return ids[0], ids[1], jobOf
}

// boundTo is a sender of one environment that reaches the job of it.
func boundTo(environmentID string, jobOf map[string]string) triggers.Sender {
	return triggers.Sender{EnvironmentID: environmentID, Identity: environmentID, Reaches: func(_ context.Context, _, targetID string) (bool, error) {
		return jobOf[environmentID] == targetID, nil
	}}
}

// waitIn opens a wait of a run of the job in its environment.
func (e *sendEnv) waitIn(t *testing.T, environmentID, jobID, key string) string {
	t.Helper()
	job, err := e.q.GetJob(t.Context(), jobID)
	require.NoError(t, err)
	status := domain.RunStateWaiting
	run := testutil.MustCreateRun(t, t.Context(), e.q, job, &testutil.RunOpts{Status: &status})
	require.NoError(t, e.q.CreateEventTrigger(t.Context(), &domain.EventTrigger{
		ID: domain.NewIDString(), EventKey: key, ProjectID: e.scope.ProjectID(), EnvironmentID: environmentID,
		SourceType: domain.EventSourceJobRun, JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 300,
		RequestedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour), TriggerType: domain.TriggerTypeEvent,
	}))
	return run.ID
}

// payloads are the payloads of the runs events started, by job.
func (e *sendEnv) payloads(t *testing.T) map[string]string {
	t.Helper()
	rows, err := e.db.Pool.Query(t.Context(), `SELECT definition_id::text, payload::text FROM runs WHERE project_id = $1 AND triggered_by = 'event'`, e.scope.ProjectID())
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var job, payload string
		require.NoError(t, rows.Scan(&job, &payload))
		require.NotContains(t, out, job, "a target started twice")
		out[job] = payload
	}
	require.NoError(t, rows.Err())
	return out
}

// received are the payloads that ended the waits of a run, in order.
func (e *sendEnv) received(t *testing.T, runID string) []string {
	t.Helper()
	rows, err := e.db.Pool.Query(t.Context(), `SELECT response_payload::text FROM run_waits WHERE run_id = $1 AND status = 'received' ORDER BY id`, runID)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return got
}

func TestSend_REST584_WhatASenderDoesNotReachStaysDueForOneThatDoes(t *testing.T) {
	const ofStaging, ofProduction, ofProject = `{"from": "staging"}`, `{"from": "production"}`, `{"from": "project"}`

	t.Run("the targets of a source get the payload of the first sender that reaches them", func(t *testing.T) {
		e := newSendEnv(t)
		production, staging, jobOf := e.environments(t)
		src := e.source(t, [2]string{"job", jobOf[production]}, [2]string{"job", jobOf[staging]}, [2]string{"job", e.job.ID})
		req := triggers.SendRequest{Source: src.Name, DedupeKey: "evt", Payload: json.RawMessage(ofStaging), Sender: boundTo(staging, jobOf)}

		first := e.send(t, req)
		assert.Equal(t, 1, first.Started)
		assert.Equal(t, 2, first.Unreached)
		require.Len(t, first.Outcomes, 1, "a sender hears nothing of a target it does not reach")

		req.Payload, req.Sender = json.RawMessage(ofProduction), boundTo(production, jobOf)
		second := e.send(t, req)
		assert.True(t, second.Duplicate)
		assert.Equal(t, first.EventID, second.EventID)
		assert.Equal(t, 1, second.Started)
		assert.Equal(t, 1, second.Unreached)
		require.Len(t, second.Outcomes, 1)

		req.Payload, req.Sender = json.RawMessage(ofProject), triggers.Sender{}
		third := e.send(t, req)
		assert.Equal(t, 1, third.Started)
		assert.Zero(t, third.Unreached)
		assert.Len(t, third.Outcomes, 3)

		for _, sender := range []triggers.Sender{{}, boundTo(staging, jobOf), boundTo(production, jobOf)} {
			req.Sender = sender
			again := e.send(t, req)
			assert.Zero(t, again.Started+again.Unreached)
		}
		assert.Equal(t, map[string]string{jobOf[staging]: ofStaging, jobOf[production]: ofProduction, e.job.ID: ofProject}, e.payloads(t))
		assert.Equal(t, 1, e.events(t))
	})

	t.Run("a filter decides with the payload of a sender that reaches the target", func(t *testing.T) {
		e := newSendEnv(t)
		production, staging, jobOf := e.environments(t)
		src := &domain.EventSource{ProjectID: e.scope.ProjectID(), Name: "src", Enabled: true}
		require.NoError(t, e.q.CreateEventSource(t.Context(), src))
		require.NoError(t, e.q.CreateEventSubscription(t.Context(), &domain.EventSubscription{
			SourceID: src.ID, TargetType: "job", TargetID: jobOf[production], Enabled: true,
			FilterExpr: json.RawMessage(`{"eq":[["from","production"]]}`),
		}))
		req := triggers.SendRequest{Source: "src", DedupeKey: "evt", Payload: json.RawMessage(ofStaging), Sender: boundTo(staging, jobOf)}
		assert.Equal(t, 1, e.send(t, req).Unreached)
		req.Payload, req.Sender = json.RawMessage(ofProduction), boundTo(production, jobOf)
		assert.Equal(t, 1, e.send(t, req).Started)

		// A sender that reaches the target and whose payload the filter leaves out has decided too.
		req.DedupeKey, req.Payload = "evt-2", json.RawMessage(ofStaging)
		assert.Zero(t, e.send(t, req).Started)
		req.Payload = json.RawMessage(ofProduction)
		assert.Zero(t, e.send(t, req).Started)
	})

	t.Run("a target that failed starts with the payload of the send that starts it", func(t *testing.T) {
		e := newSendEnv(t)
		production, staging, jobOf := e.environments(t)
		src := e.source(t, [2]string{"job", jobOf[production]})
		working := e.config.Starters["job"]
		e.config.Starters["job"] = triggers.StarterFunc(func(context.Context, store.DBTX, triggers.Start) (triggers.Started, error) {
			return triggers.Started{}, errors.New("the queue is away")
		})
		e.rebuild(t)
		req := triggers.SendRequest{Source: src.Name, DedupeKey: "evt", Payload: json.RawMessage(ofProject)}
		assert.True(t, e.send(t, req).Retry)
		e.config.Starters["job"] = working
		e.rebuild(t)

		req.Payload, req.Sender = json.RawMessage(ofStaging), boundTo(staging, jobOf)
		unreached := e.send(t, req)
		assert.Equal(t, 1, unreached.Unreached)
		assert.False(t, unreached.Retry)
		req.Payload, req.Sender = json.RawMessage(ofProduction), boundTo(production, jobOf)
		assert.Equal(t, 1, e.send(t, req).Started)
		assert.Equal(t, map[string]string{jobOf[production]: ofProduction}, e.payloads(t))
	})

	t.Run("a signature that was used does what is left of its event and no more", func(t *testing.T) {
		e := newSendEnv(t)
		production, staging, jobOf := e.environments(t)
		src := e.source(t, [2]string{"job", jobOf[production]}, [2]string{"job", jobOf[staging]})
		_, err := e.db.Pool.Exec(t.Context(), `UPDATE event_sources SET signature_header = 'X-Sig', signature_algorithm = 'hmac-sha256',
			signature_secret_enc = 'secret' WHERE id = $1`, src.ID)
		require.NoError(t, err)
		e.config.Signatures.Validate = func(_, _ string, _ []byte, header string) (string, error) { return header, nil }
		e.rebuild(t)
		req := triggers.SendRequest{
			Source: src.Name, Payload: json.RawMessage(ofStaging), Sender: boundTo(staging, jobOf), Header: func(string) string { return "signed" },
		}
		assert.Equal(t, 1, e.send(t, req).Started)
		replayed := func(req triggers.SendRequest) {
			t.Helper()
			_, err := e.service.Send(t.Context(), e.scope, &req)
			require.ErrorIs(t, err, triggers.ErrSignatureReplayed)
		}
		replayed(req)
		req.Sender = boundTo(production, jobOf)
		other := req
		other.DedupeKey = "another event"
		replayed(other)
		assert.Equal(t, 1, e.send(t, req).Started)
		replayed(req)
		assert.Equal(t, 2, e.started(t))
		assert.Equal(t, 1, e.events(t))
	})

	for name, withSource := range map[string]bool{"the waits on a key": false, "the waits on a key beside a source": true} {
		t.Run(name, func(t *testing.T) {
			e := newSendEnv(t)
			production, staging, jobOf := e.environments(t)
			inProduction, inStaging, inNone := e.waitIn(t, production, jobOf[production], "paid"), e.waitIn(t, staging, jobOf[staging], "paid"), e.wait(t, "paid")
			req := triggers.SendRequest{Key: "paid", DedupeKey: "evt", Payload: json.RawMessage(ofStaging), Sender: boundTo(staging, jobOf)}
			if withSource {
				req.Source = e.source(t).Name
			}
			assert.Equal(t, int64(1), e.send(t, req).Wakes.Sent)
			req.Payload, req.Sender = json.RawMessage(ofProduction), boundTo(production, jobOf)
			second := e.send(t, req)
			assert.Equal(t, int64(1), second.Wakes.Sent)
			assert.Equal(t, []domain.InboundEventOutcome{{TargetType: triggers.TargetWait, Result: domain.InboundEventSent}}, second.Outcomes)
			req.Payload, req.Sender = json.RawMessage(ofProject), triggers.Sender{}
			assert.Equal(t, int64(1), e.send(t, req).Wakes.Sent)
			for _, sender := range []triggers.Sender{{}, boundTo(staging, jobOf), boundTo(production, jobOf)} {
				req.Sender = sender
				assert.Zero(t, e.send(t, req).Wakes.Sent)
			}
			e.deliver(t)
			assert.Equal(t, []string{ofStaging}, e.received(t, inStaging))
			assert.Equal(t, []string{ofProduction}, e.received(t, inProduction))
			assert.Equal(t, []string{ofProject}, e.received(t, inNone))

			// The waits of a run that opens its next one are still decided by the first sender.
			require.NoError(t, e.q.CreateEventTrigger(t.Context(), &domain.EventTrigger{
				ID: domain.NewIDString(), EventKey: "paid", ProjectID: e.scope.ProjectID(), EnvironmentID: staging,
				SourceType: domain.EventSourceJobRun, JobRunID: inStaging, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 300,
				RequestedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour), TriggerType: domain.TriggerTypeEvent,
			}))
			e.deliver(t)
			assert.Equal(t, []string{ofStaging}, e.received(t, inStaging), "a run takes one event once")
			assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key IS NOT NULL`, e.scope.ProjectID()))
		})
	}

	t.Run("a sender without a key leaves the waits of another environment", func(t *testing.T) {
		e := newSendEnv(t)
		production, staging, jobOf := e.environments(t)
		waiting := e.waitIn(t, production, jobOf[production], "paid")
		src := e.source(t)
		e.send(t, triggers.SendRequest{Source: src.Name, DedupeKey: "evt", Payload: json.RawMessage(ofStaging), Sender: boundTo(staging, jobOf)})
		e.send(t, triggers.SendRequest{Source: src.Name, Key: "paid", DedupeKey: "evt", Payload: json.RawMessage(ofProduction), Sender: boundTo(production, jobOf)})
		e.deliver(t)
		assert.Equal(t, []string{ofProduction}, e.received(t, waiting))
	})
}

// Two senders follow the pages of one send by prefix at their own pace, and every wait gets the payload of the first
// one that reaches it.
func TestSend_REST585_SendersOfOneSendByPrefixShareTheWaits(t *testing.T) {
	for name, projectFirst := range map[string]bool{"the sender of one environment first": false, "the sender of the project first": true} {
		t.Run(name, func(t *testing.T) {
			e := newSendEnv(t)
			production, staging, jobOf := e.environments(t)
			const each = 1100
			for _, env := range []string{production, staging} {
				_, err := e.db.Pool.Exec(t.Context(), `
					INSERT INTO run_waits (id, event_key, project_id, environment_id, source_type, job_run_id, status, timeout_secs, requested_at, expires_at, trigger_type)
					SELECT uuidv7()::text, 'order-' || lpad(n::text, 5, '0'), $1, $2, 'job_run', $3, 'waiting', 300, now(), now() + interval '1 hour', 'event'
					FROM generate_series(1, $4) n`, e.scope.ProjectID(), env, e.waitIn(t, env, jobOf[env], "other"), each)
				require.NoError(t, err)
			}
			all := triggers.SendRequest{KeyPrefix: "order-", DedupeKey: "evt", Payload: json.RawMessage(`{}`)}
			own := all
			own.Sender = boundTo(staging, jobOf)
			page := func(req *triggers.SendRequest) bool {
				got := e.send(t, *req)
				repeat := e.send(t, *req)
				assert.Zero(t, repeat.Wakes.Sent)
				assert.Equal(t, got.Wakes.Next, repeat.Wakes.Next)
				req.After = got.Wakes.Next
				return got.Wakes.More
			}
			first, second := &own, &all
			if projectFirst {
				first, second = second, first
			}
			for more, left := true, true; more || left; {
				if more {
					more = page(first)
				}
				if left {
					left = page(second)
				}
			}
			for _, env := range []string{production, staging} {
				assert.Equal(t, each, e.count(t, `
					SELECT count(*) FROM run_waits w JOIN events ev ON ev.project_id = w.project_id AND ev.event_key = w.event_key
						AND (ev.environment_id = w.environment_id
							OR (ev.any_environment AND (w.environment_id = ANY(ev.except_environment_ids)) IS NOT TRUE))
					WHERE w.project_id = $1 AND w.environment_id = $2 AND w.event_key LIKE 'order-%'`, e.scope.ProjectID(), env),
					"each wait is reached once")
			}
		})
	}
}

// Senders of every reach send one event at the same moment. One that meets another is told to send again, and at the
// end every target and wait had the event once, from a sender that reaches it.
func TestSend_REST584_SendersAtTheSameMomentStartNothingTwice(t *testing.T) {
	e := newSendEnv(t)
	production, staging, jobOf := e.environments(t)
	src := e.source(t, [2]string{"job", jobOf[production]}, [2]string{"job", jobOf[staging]})
	senders := map[string]triggers.Sender{"production": boundTo(production, jobOf), "staging": boundTo(staging, jobOf), "project": {}}
	for round := range 10 {
		key := "paid-" + uuid.NewString()
		waits := map[string]string{
			production: e.waitIn(t, production, jobOf[production], key), staging: e.waitIn(t, staging, jobOf[staging], key),
		}
		before := e.started(t)
		group := tasks.New(t)
		for name, sender := range senders {
			for range 2 {
				group.Go(func() {
					req := triggers.SendRequest{
						Source: src.Name, Key: key, DedupeKey: key, Payload: json.RawMessage(`{"from": "` + name + `"}`), Sender: sender,
					}
					for {
						_, err := e.service.Send(t.Context(), e.scope, &req)
						if !errors.Is(err, triggers.ErrInFlight) {
							assert.NoError(t, err)
							return
						}
						time.Sleep(time.Millisecond)
					}
				})
			}
		}
		group.Wait()
		assert.Equal(t, 2, e.started(t)-before, "round %d", round)
		e.deliver(t)
		for env, run := range waits {
			got := e.received(t, run)
			require.Len(t, got, 1)
			foreign := map[string]string{production: "staging", staging: "production"}[env]
			assert.NotContains(t, got[0], foreign)
		}
	}
	assert.Zero(t, e.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND triggered_by = 'event'
		AND ((definition_id = $2 AND payload->>'from' = 'staging') OR (definition_id = $3 AND payload->>'from' = 'production'))`,
		e.scope.ProjectID(), jobOf[production], jobOf[staging]))
}
