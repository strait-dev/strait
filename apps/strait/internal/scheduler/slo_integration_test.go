//go:build integration

package scheduler_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/pubsub"
	"strait/internal/scheduler"
	"strait/internal/store"
)

// silentSinks takes the live updates and cache messages of a relay.
type silentSinks struct{}

func (silentSinks) PublishBatch(context.Context, []pubsub.PubSubMessage) error { return nil }
func (silentSinks) PublishInvalidations(context.Context, []domain.CacheInvalidation) error {
	return nil
}

type sloFixture struct {
	retentionFixture

	evaluator *scheduler.SLOEvaluator
}

func newSLOFixture(t *testing.T) sloFixture {
	t.Helper()
	f := newRetentionFixture(t)
	return sloFixture{retentionFixture: f, evaluator: scheduler.NewSLOEvaluator(f.q, slog.New(slog.DiscardHandler))}
}

// jobWithRuns is a job of a new project with that many completed and failed runs.
func (f sloFixture) jobWithRuns(completed, failed int) *domain.Job {
	f.t.Helper()
	projectID := intNewID()
	require.NoError(f.t, f.q.CreateProject(f.ctx, &domain.Project{ID: projectID, OrgID: intNewID(), Name: projectID}))
	job := intCreateJob(f.t, f.ctx, f.q, projectID)
	samples := lo.Times(completed+failed, func(i int) store.JobRunSample {
		state := domain.RunStateCompleted
		if i >= completed {
			state = domain.RunStateFailed
		}
		return store.JobRunSample{
			ProjectID: projectID, JobID: job.ID, CreatedAt: time.Now(), State: state, Duration: new(time.Second),
		}
	})
	require.NoError(f.t, f.q.FoldJobRunStats(f.ctx, store.NewSystemScope("slo-test"), samples))
	return job
}

func (f sloFixture) objective(projectID, jobID string) string {
	f.t.Helper()
	id := intNewID()
	f.exec(`INSERT INTO job_slos (id, job_id, project_id, metric, target, window_hours) VALUES ($1, $2, $3, 'success_rate', 0.9, 24)`,
		id, jobID, projectID)
	return id
}

func (f sloFixture) subscribe(projectID string, types ...string) string {
	f.t.Helper()
	sub := &domain.WebhookSubscription{
		ID: intNewID(), ProjectID: projectID, WebhookURL: "https://example.com/" + intNewID(), EventTypes: types, Active: true, Secret: "secret",
	}
	require.NoError(f.t, f.q.CreateWebhookSubscription(f.ctx, sub))
	return sub.ID
}

func (f sloFixture) drain() {
	f.t.Helper()
	relay, err := events.NewRelay(events.Config{
		Store: events.NewStore(f.q),
		Dial: func(ctx context.Context) (events.Listener, error) {
			return store.DialOutboxListener(ctx, f.db.ConnStr)
		},
		Realtime: silentSinks{}, Cache: silentSinks{}, Logger: slog.New(slog.DiscardHandler),
	})
	require.NoError(f.t, err)
	require.NoError(f.t, relay.Drain(f.ctx))
}

func TestSLOBudgetWarningEvents(t *testing.T) {
	t.Run("INS-062 INS-069 each matching subscription of the objective's project gets one delivery through the relay", func(t *testing.T) {
		f := newSLOFixture(t)
		low, healthy := f.jobWithRuns(1, 9), f.jobWithRuns(10, 0)
		lowSLO, healthySLO := f.objective(low.ProjectID, low.ID), f.objective(healthy.ProjectID, healthy.ID)
		exact := f.subscribe(low.ProjectID, domain.WebhookEventSLOBudgetWarning)
		every := f.subscribe(low.ProjectID, "*")
		f.subscribe(low.ProjectID, domain.WebhookEventRunFailed)
		f.subscribe(healthy.ProjectID, "*")
		f.exec(`DELETE FROM event_outbox`)

		require.NoError(t, f.evaluator.Evaluate(f.ctx))
		assert.Zero(t, f.count(`SELECT count(*) FROM webhook_deliveries`), "the evaluator writes the event only")
		f.drain()
		f.drain()

		rows, err := f.db.Pool.Query(f.ctx, `SELECT subscription_id::text, project_id::text, payload::text FROM webhook_deliveries`)
		require.NoError(t, err)
		defer rows.Close()
		var told []string
		for rows.Next() {
			var sub, project, payload string
			require.NoError(t, rows.Scan(&sub, &project, &payload))
			told = append(told, sub)
			assert.Equal(t, low.ProjectID, project)
			var body struct {
				SLOID   string  `json:"slo_id"`
				JobID   string  `json:"job_id"`
				Current float64 `json:"current_value"`
				EventID string  `json:"event_id"`
				Version int     `json:"version"`
			}
			require.NoError(t, json.Unmarshal([]byte(payload), &body))
			assert.Equal(t, lowSLO, body.SLOID)
			assert.Equal(t, low.ID, body.JobID)
			assert.InDelta(t, 0.1, body.Current, 1e-9)
			assert.NotEmpty(t, body.EventID)
			assert.Equal(t, 1, body.Version)
		}
		require.NoError(t, rows.Err())
		assert.ElementsMatch(t, []string{exact, every}, told)
		for _, id := range []string{lowSLO, healthySLO} {
			assert.Equal(t, 1, f.count(`SELECT count(*) FROM job_slo_evaluations WHERE slo_id = $1`, id))
		}
	})

	t.Run("INS-069 an objective on a job of another project is not evaluated", func(t *testing.T) {
		f := newSLOFixture(t)
		job, other := f.jobWithRuns(1, 9), f.jobWithRuns(10, 0)
		foreign := f.objective(other.ProjectID, job.ID)
		f.exec(`DELETE FROM event_outbox`)

		require.NoError(t, f.evaluator.Evaluate(f.ctx))

		assert.Zero(t, f.count(`SELECT count(*) FROM job_slo_evaluations WHERE slo_id = $1`, foreign))
		assert.Zero(t, f.count(`SELECT count(*) FROM event_outbox WHERE topic = $1`, store.TopicSLOBudgetWarning))
		listed, err := f.q.ListJobSLOs(f.ctx, job.ID)
		require.NoError(t, err)
		assert.Empty(t, listed)
	})

	t.Run("INS-062 INS-069 the store writes neither the evaluation nor the event for another project", func(t *testing.T) {
		f := newSLOFixture(t)
		job, other := f.jobWithRuns(1, 9), f.jobWithRuns(10, 0)
		slo := f.objective(job.ProjectID, job.ID)
		f.exec(`DELETE FROM event_outbox`)
		evaluation := &domain.JobSLOEvaluation{ID: intNewID(), SLOID: slo, CurrentValue: 0.1, EvaluatedAt: time.Now()}
		warning := &store.SLOBudgetWarning{SLOID: slo, JobID: job.ID}

		wrong, err := store.NewProjectScope(other.ProjectID)
		require.NoError(t, err)
		require.ErrorIs(t, f.q.RecordSLOEvaluation(f.ctx, wrong, evaluation, warning), store.ErrJobSLONotFound)
		assert.Zero(t, f.count(`SELECT count(*) FROM job_slo_evaluations`))
		assert.Zero(t, f.count(`SELECT count(*) FROM event_outbox`))

		right, err := store.NewProjectScope(job.ProjectID)
		require.NoError(t, err)
		require.NoError(t, f.q.RecordSLOEvaluation(f.ctx, right, evaluation, warning))
		require.Error(t, f.q.RecordSLOEvaluation(f.ctx, right, evaluation, warning), "the same evaluation again")
		assert.Equal(t, 1, f.count(`SELECT count(*) FROM event_outbox WHERE project_id = $1 AND aggregate_id = $2`, job.ProjectID, slo),
			"a refused evaluation leaves no event")
	})
}
