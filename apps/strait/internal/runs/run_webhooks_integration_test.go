//go:build integration

package runs_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/runs"
	"strait/internal/store"
)

type webhookBody struct {
	Type        string `json:"type"`
	Status      string `json:"status"`
	Kind        string `json:"kind"`
	RunID       string `json:"run_id"`
	ParentRunID string `json:"parent_run_id"`
	Target      struct {
		ID, Kind  string
		VersionID string `json:"version_id"`
	} `json:"target"`
}

// webhooksEnv is a controlsEnv whose project has webhook subscriptions, and the relay that serves them.
type webhooksEnv struct {
	*controlsEnv

	relay *events.Relay
}

func newWebhooksEnv(t *testing.T) webhooksEnv {
	t.Helper()
	e := webhooksEnv{controlsEnv: newControlsEnv(t)}
	key, err := store.DeriveAuditSigningKey("run-webhooks-test-secret")
	require.NoError(t, err)
	queries := store.New(e.db.Pool)
	queries.SetAuditSigningKey(key)
	e.relay, err = events.NewRelay(events.Config{
		Store: events.NewStore(queries),
		Dial: func(ctx context.Context) (events.Listener, error) {
			return store.DialOutboxListener(ctx, e.db.ConnStr)
		},
		Logger: slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	return e
}

func (e webhooksEnv) subscribe(t *testing.T, label string, kinds []domain.RunKind, topLevelOnly bool, types ...string) string {
	t.Helper()
	sub := &domain.WebhookSubscription{
		ProjectID: e.project, WebhookURL: "https://example.com/" + label, EventTypes: types, Secret: "whsec_" + label, Active: true,
		Kinds: kinds, TopLevelOnly: topLevelOnly,
	}
	require.NoError(t, e.store.CreateWebhookSubscription(t.Context(), sub))
	return sub.ID
}

// sent publishes what happened, twice, and returns the body of each delivery of the subscription by its run.
func (e webhooksEnv) sent(t *testing.T, subscription string) map[string][]webhookBody {
	t.Helper()
	require.NoError(t, e.relay.Drain(t.Context()))
	require.NoError(t, e.relay.Drain(t.Context()))
	rows, err := e.db.Pool.Query(t.Context(), `SELECT payload FROM webhook_deliveries WHERE subscription_id = $1`, subscription)
	require.NoError(t, err)
	bodies, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (body webhookBody, err error) {
		var raw []byte
		if err := row.Scan(&raw); err != nil {
			return body, err
		}
		return body, json.Unmarshal(raw, &body)
	})
	require.NoError(t, err)
	return lo.GroupBy(bodies, func(b webhookBody) string { return b.RunID })
}

var endTypes = []string{"run.completed", "run.failed", "run.timed_out", "run.canceled"}

func TestREST582_EveryEndOfARunSendsItsWebhookOnce(t *testing.T) {
	e := newWebhooksEnv(t)
	ends := e.subscribe(t, "ends", nil, false, endTypes...)
	type end struct {
		kind  domain.RunKind
		state domain.RunStateName
	}
	want := map[string]end{}
	for _, kind := range kindCases() {
		states := domain.FinalRunStates()
		if kind.kind == domain.RunKindPipeline {
			states = []domain.RunStateName{domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateCanceled}
		}
		for _, state := range states {
			run := kind.make(e.controlsEnv, t)
			if state == domain.RunStateExpired {
				e.move(t, run, domain.RunStateQueued, state, map[string]any{"finished_at": time.Now()})
			} else {
				e.end(t, kind.kind, run, state)
			}
			want[run] = end{kind.kind, state}
		}
		// A person ends it, alone and with others.
		alone, together := kind.make(e.controlsEnv, t), kind.make(e.controlsEnv, t)
		_, err := e.controls.Cancel(t.Context(), e.scope, alone, runs.Request{})
		require.NoError(t, err)
		_, err = e.controls.CancelAll(t.Context(), e.scope, []string{together, alone}, runs.Request{})
		require.NoError(t, err)
		want[alone], want[together] = end{kind.kind, domain.RunStateCanceled}, end{kind.kind, domain.RunStateCanceled}
	}

	sent := e.sent(t, ends)

	for run, w := range want {
		require.Len(t, sent[run], 1, "%s %s", w.kind, w.state)
		body := sent[run][0]
		wantType := "run." + string(w.state)
		switch w.state {
		case domain.RunStateDeadLetter:
			wantType = "run.failed"
		case domain.RunStateExpired:
			wantType = "run.canceled"
		}
		assert.Equal(t, wantType, body.Type)
		assert.Equal(t, string(w.state), body.Status)
		assert.Equal(t, string(w.kind), body.Kind)
		assert.Equal(t, string(w.kind), body.Target.Kind)
		var definition, version string
		require.NoError(t, e.db.Pool.QueryRow(t.Context(), `SELECT definition_id::text, COALESCE(version_id::text, pipeline_version_id, '')
			FROM runs WHERE id = $1`, run).Scan(&definition, &version))
		assert.Equal(t, definition, body.Target.ID)
		assert.Equal(t, version, body.Target.VersionID)
		assert.NotEmpty(t, version, "%s", w.kind)
		assert.Empty(t, body.ParentRunID)
	}
}

func TestREST583_ASubscriptionGetsTheRunsItNames(t *testing.T) {
	e := newWebhooksEnv(t)
	all := e.subscribe(t, "all", nil, false, endTypes...)
	pipelineOnly := e.subscribe(t, "pipelines", []domain.RunKind{domain.RunKindPipeline}, false, endTypes...)
	topLevel := e.subscribe(t, "top", nil, true, endTypes...)
	jobsAndWorkflows := e.subscribe(t, "two", []domain.RunKind{domain.RunKindJob, domain.RunKindWorkflow}, true, "run.canceled")
	job, pipeline, workflow := e.jobRun(t, ""), e.pipelineRun(t), e.workflowRun(t)
	child, step := e.jobRun(t, job), e.stepJobRun(t, pipeline)
	for _, run := range []string{job, pipeline, workflow} {
		_, err := e.controls.Cancel(t.Context(), e.scope, run, runs.Request{})
		require.NoError(t, err)
	}
	require.Equal(t, domain.RunStateCanceled, e.state(t, child))
	require.Equal(t, domain.RunStateCanceled, e.state(t, step))

	sent := e.sent(t, all)

	assert.ElementsMatch(t, []string{job, child, pipeline, step, workflow}, lo.Keys(sent))
	require.Len(t, sent[child], 1)
	assert.Equal(t, job, sent[child][0].ParentRunID)
	require.Len(t, sent[step], 1)
	assert.Equal(t, pipeline, sent[step][0].ParentRunID, "the run of a step is started by the pipeline run")
	assert.ElementsMatch(t, []string{pipeline}, lo.Keys(e.sent(t, pipelineOnly)))
	assert.ElementsMatch(t, []string{job, pipeline, workflow}, lo.Keys(e.sent(t, topLevel)))
	assert.ElementsMatch(t, []string{job, workflow}, lo.Keys(e.sent(t, jobsAndWorkflows)))
}
