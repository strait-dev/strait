package events

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// runFactsCase is one run of each kind that ended the same way, and one that another run started.
type runFactsCase struct {
	project string
	memory  *relayMemory
}

func newRunFactsCase(t *testing.T, state string) runFactsCase {
	t.Helper()
	c := runFactsCase{project: testutil.ID("facts-project"), memory: newRelayMemory()}
	c.memory.facts = map[string]RunFacts{}
	for i, kind := range []domain.RunKind{domain.RunKindJob, domain.RunKindWorkflow, domain.RunKindPipeline} {
		for j, parent := range []string{"", testutil.ID("facts-parent")} {
			run := c.run(kind, parent != "")
			c.memory.facts[run] = RunFacts{
				ProjectID: c.project, Kind: kind, TargetID: testutil.ID("facts-" + string(kind)),
				VersionID: testutil.ID("facts-version"), ParentRunID: parent,
			}
			event := relayRunEvent(t, 2*i+j+1, c.project, run, topicRunStateChanged, state)
			if kind == domain.RunKindPipeline {
				event = relayPipelineEvent(t, 2*i+j+1, c.project, run, topicPipelineRunStateChanged, "running", state)
			}
			c.memory.events = append(c.memory.events, event)
		}
	}
	return c
}

func (runFactsCase) run(kind domain.RunKind, child bool) string {
	return testutil.ID("facts-run-" + string(kind) + lo.Ternary(child, "-child", ""))
}

func (c runFactsCase) subscribe(label string, filter SubscriptionFilter, types ...string) string {
	sub := relaySubscription(c.project, "https://example.com/"+label, types...)
	sub.ID = testutil.ID("facts-sub-" + label)
	c.memory.subscriptions = append(c.memory.subscriptions, sub)
	if c.memory.filters == nil {
		c.memory.filters = map[string]SubscriptionFilter{}
	}
	c.memory.filters[sub.ID] = filter
	return sub.ID
}

func (c runFactsCase) runsOf(subscription string) []string {
	return lo.FilterMap(c.memory.webhooks, func(d domain.WebhookDelivery, _ int) (string, bool) {
		return d.RunID, d.SubscriptionID == subscription
	})
}

func TestREST583_ASubscriptionNamesTheRunsItWants(t *testing.T) {
	t.Parallel()
	const job, workflow, pipeline = domain.RunKindJob, domain.RunKindWorkflow, domain.RunKindPipeline

	t.Run("kinds and top_level_only", func(t *testing.T) {
		t.Parallel()
		c := newRunFactsCase(t, "failed")
		want := map[string][]string{}
		for label, tc := range map[string]struct {
			filter SubscriptionFilter
			want   []string
		}{
			"all": {want: []string{
				c.run(job, false), c.run(job, true), c.run(workflow, false), c.run(workflow, true), c.run(pipeline, false), c.run(pipeline, true),
			}},
			"one kind":  {filter: SubscriptionFilter{Kinds: []domain.RunKind{pipeline}}, want: []string{c.run(pipeline, false), c.run(pipeline, true)}},
			"two kinds": {filter: SubscriptionFilter{Kinds: []domain.RunKind{job, workflow}}, want: []string{c.run(job, false), c.run(job, true), c.run(workflow, false), c.run(workflow, true)}},
			"top level": {filter: SubscriptionFilter{TopLevelOnly: true}, want: []string{c.run(job, false), c.run(workflow, false), c.run(pipeline, false)}},
			"both":      {filter: SubscriptionFilter{Kinds: []domain.RunKind{workflow}, TopLevelOnly: true}, want: []string{c.run(workflow, false)}},
		} {
			want[c.subscribe(label, tc.filter, domain.WebhookEventRunFailed)] = tc.want
		}
		relay, _ := newTestRelay(t, c.memory)

		require.NoError(t, relay.Drain(t.Context()))

		for subscription, runs := range want {
			assert.Equal(t, runs, c.runsOf(subscription))
		}
		assert.Len(t, c.memory.factReads, 1, "one read for the pass")
	})

	t.Run("a run that is gone, or of another project, passes no filter", func(t *testing.T) {
		t.Parallel()
		c := newRunFactsCase(t, "failed")
		foreign := c.memory.facts[c.run(workflow, false)]
		foreign.ProjectID = testutil.ID("facts-elsewhere")
		c.memory.facts = map[string]RunFacts{c.run(workflow, false): foreign}
		all := c.subscribe("all", SubscriptionFilter{}, domain.WebhookEventRunFailed)
		top := c.subscribe("top", SubscriptionFilter{TopLevelOnly: true}, domain.WebhookEventRunFailed)
		jobs := c.subscribe("jobs", SubscriptionFilter{Kinds: []domain.RunKind{job, workflow}}, domain.WebhookEventRunFailed)
		pipelines := c.subscribe("pipelines", SubscriptionFilter{Kinds: []domain.RunKind{pipeline}}, domain.WebhookEventRunFailed)
		relay, _ := newTestRelay(t, c.memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Len(t, c.runsOf(all), 6)
		assert.Empty(t, c.runsOf(top))
		assert.Empty(t, c.runsOf(jobs))
		assert.Len(t, c.runsOf(pipelines), 2, "the event itself says that it is a pipeline run")
		assert.NotContains(t, string(c.memory.webhooks[2].Payload), `"target"`)
	})

	t.Run("a held run is a workflow run, and no other event is filtered", func(t *testing.T) {
		t.Parallel()
		c := newRunFactsCase(t, "failed")
		run, child := c.run(workflow, false), c.run(workflow, true)
		held := func(seq int, runID string) store.OutboxEvent {
			return relayCapturedEvent(t, seq, c.project, store.TopicWorkflowRunVersionHeld, "run", runID, map[string]any{
				"run_id": runID, "workflow_id": testutil.ID("facts-workflow"), "version_id": testutil.ID("facts-version"), "code_version": "b1",
			})
		}
		c.memory.events = []store.OutboxEvent{
			held(1, run), held(2, child),
			relayCapturedEvent(t, 3, c.project, topicPipelineRunUndoChanged, "pipeline_run", c.run(pipeline, true), map[string]any{
				"pipeline_run_id": c.run(pipeline, true), "pipeline_id": testutil.ID("facts-pipeline"), "state": "failed", "undo_state": "failed",
			}),
		}
		top := c.subscribe("top", SubscriptionFilter{Kinds: []domain.RunKind{workflow}, TopLevelOnly: true}, "*")
		jobs := c.subscribe("jobs", SubscriptionFilter{Kinds: []domain.RunKind{job}}, "*")
		relay, _ := newTestRelay(t, c.memory)

		require.NoError(t, relay.Drain(t.Context()))

		types := func(subscription string) []string {
			return lo.FilterMap(c.memory.webhooks, func(d domain.WebhookDelivery, _ int) (string, bool) {
				var body struct {
					Type string `json:"type"`
				}
				require.NoError(t, json.Unmarshal(d.Payload, &body))
				return body.Type, d.SubscriptionID == subscription
			})
		}
		assert.Equal(t, []string{"run.version_held", pipelineUndoType}, types(top))
		assert.Equal(t, []string{pipelineUndoType}, types(jobs))
	})

	t.Run("a read that fails publishes nothing", func(t *testing.T) {
		t.Parallel()
		for _, read := range []string{"facts", "filters"} {
			c := newRunFactsCase(t, "failed")
			c.subscribe("all", SubscriptionFilter{}, "*")
			c.memory.fail[read] = errors.New("database is gone")
			relay, _ := newTestRelay(t, c.memory)

			require.ErrorIs(t, relay.Drain(t.Context()), c.memory.fail[read])
			assert.Empty(t, c.memory.webhooks)
			assert.Empty(t, c.memory.published)
		}
	})
}

func TestREST582_AWebhookSaysWhatRunItIsAbout(t *testing.T) {
	t.Parallel()
	for state, eventType := range map[string]string{
		"completed": "run.completed", "failed": "run.failed", "timed_out": "run.timed_out", "canceled": "run.canceled",
		"expired": "run.canceled", "dead_letter": "run.failed",
	} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			c := newRunFactsCase(t, state)
			c.subscribe("ends", SubscriptionFilter{}, "run.completed", "run.failed", "run.timed_out", "run.canceled")
			relay, _ := newTestRelay(t, c.memory)

			require.NoError(t, relay.Drain(t.Context()))

			require.Len(t, c.memory.webhooks, 6, "one for each run")
			for _, delivery := range c.memory.webhooks {
				facts := c.memory.facts[delivery.RunID]
				var body struct {
					Type      string     `json:"type"`
					Status    string     `json:"status"`
					Kind      string     `json:"kind"`
					RunID     string     `json:"run_id"`
					JobID     string     `json:"job_id"`
					ParentRun string     `json:"parent_run_id"`
					Target    *runTarget `json:"target"`
				}
				require.NoError(t, json.Unmarshal(delivery.Payload, &body))
				assert.Equal(t, eventType, body.Type)
				assert.Equal(t, state, body.Status, "the real status, whatever the name of the event")
				assert.Equal(t, string(facts.Kind), body.Kind)
				assert.Equal(t, delivery.RunID, body.RunID)
				assert.Equal(t, facts.ParentRunID, body.ParentRun)
				wantJob := lo.Ternary(facts.Kind == domain.RunKindJob, facts.TargetID, "")
				assert.Equal(t, wantJob, body.JobID)
				assert.Equal(t, wantJob, delivery.JobID)
				wantTarget := facts.TargetID
				if facts.Kind == domain.RunKindPipeline {
					wantTarget = testutil.ID("relay-pipeline")
				}
				assert.Equal(t, &runTarget{ID: wantTarget, Kind: facts.Kind, VersionID: facts.VersionID}, body.Target)
			}
		})
	}
}
