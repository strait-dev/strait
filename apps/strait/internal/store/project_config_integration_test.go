//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestReadProjectConfig_BUN049(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID, otherID := testutil.ID("config-read"), testutil.ID("config-read-other")
	scope := scopedProject(projectID)

	fill := func(projectID string) (job *domain.Job, pipeline *domain.Pipeline) {
		scope := scopedProject(projectID)
		job = baseJob(newID(), projectID)
		require.NoError(t, q.CreateJob(ctx, job))
		require.NoError(t, q.CreateJobGroup(ctx, scope, &domain.JobGroup{ProjectID: projectID, Name: "group", Slug: "group"}))
		require.NoError(t, q.CreateEnvironment(ctx, scope, &domain.Environment{ProjectID: projectID, Name: "qa", Slug: "qa"}))
		pipeline = testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: new(projectID)})
		require.NoError(t, q.PublishPipeline(ctx, pipeline, []domain.PipelineStep{{JobID: job.ID, StepRef: "only"}}))
		return job, pipeline
	}
	job, pipeline := fill(projectID)
	otherJob, _ := fill(otherID)
	require.NoError(t, q.CreateSchedule(ctx, scopedProject(otherID), &domain.Schedule{
		TargetKind: domain.ScheduleTargetJob, TargetID: otherJob.ID, Name: "other", Cron: "0 9 * * *", Payload: json.RawMessage(`{}`),
	}))
	inactive := newConfigSubscription(projectID, "https://hooks.example.com/a", false)
	require.NoError(t, q.CreateWebhookSubscription(ctx, inactive))
	active := newConfigSubscription(projectID, "https://hooks.example.com/a", true)
	require.NoError(t, q.CreateWebhookSubscription(ctx, active))
	require.NoError(t, q.CreateWebhookSubscription(ctx, newConfigSubscription(otherID, "https://hooks.example.com/b", true)))

	for i, target := range []struct{ kind, id string }{{"job", job.ID}, {"pipeline", pipeline.ID}, {"job", job.ID}} {
		schedule := &domain.Schedule{TargetKind: domain.ScheduleTargetKind(target.kind), TargetID: target.id, Name: fmt.Sprintf("s%d", i), Cron: "0 9 * * *", Payload: json.RawMessage(`{}`)}
		require.NoError(t, q.CreateSchedule(ctx, scope, schedule))
	}
	// The pipeline brings one of its own.
	listed, err := q.ListSchedules(ctx, scope, store.ScheduleFilter{}, 10, nil)
	require.NoError(t, err)
	require.Len(t, listed, 4)
	slices.SortFunc(listed, func(a, b domain.Schedule) int { return strings.Compare(a.ID, b.ID) })

	config, err := q.ReadProjectConfig(ctx, scope)
	require.NoError(t, err)

	assert.Equal(t, listed, config.Schedules)
	require.Len(t, config.Jobs, 1)
	assert.Equal(t, job.ID, config.Jobs[0].ID)
	require.Len(t, config.JobGroups, 1)
	assert.Equal(t, "group", config.JobGroups[0].Slug)
	require.Len(t, config.Pipelines, 1)
	assert.Equal(t, pipeline.ID, config.Pipelines[0].ID)
	require.Len(t, config.Steps[pipeline.ID], 1)
	assert.Equal(t, "only", config.Steps[pipeline.ID][0].StepRef)
	assert.Len(t, config.Steps, 1, "only the pipelines of the project have steps here")
	for _, env := range config.Environments {
		assert.Equal(t, projectID, env.ProjectID)
	}
	require.Len(t, config.Subscriptions, 2, "an inactive subscription is read too")
	assert.Equal(t, active.ID, config.Subscriptions[0].ID, "the active one comes first")
	assert.Equal(t, inactive.ID, config.Subscriptions[1].ID)
}

func newConfigSubscription(projectID, url string, active bool) *domain.WebhookSubscription {
	return &domain.WebhookSubscription{
		ID: newID(), ProjectID: projectID, WebhookURL: url, EventTypes: []string{domain.WebhookEventRunCompleted},
		Secret: "whsec_config_subscription_secret", Active: active,
	}
}

func TestUpdateWebhookSubscription_BUN053(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("subscription-update")
	scope := scopedProject(projectID)
	sub := newConfigSubscription(projectID, "https://hooks.example.com/a", true)
	require.NoError(t, q.CreateWebhookSubscription(ctx, sub))
	before, err := q.GetWebhookSubscription(ctx, sub.ID)
	require.NoError(t, err)

	t.Run("writes the event types and the state only", func(t *testing.T) {
		changed := *before
		changed.EventTypes, changed.Active = []string{domain.WebhookEventRunFailed}, false
		changed.WebhookURL = "https://elsewhere.example.com"
		require.NoError(t, q.UpdateWebhookSubscription(ctx, scope, &changed))
		after, err := q.GetWebhookSubscription(ctx, sub.ID)
		require.NoError(t, err)
		want := *before
		want.EventTypes, want.Active = changed.EventTypes, false
		testutil.AssertEqual(t, want, *after)
	})
	t.Run("BUN-056 another project cannot change it", func(t *testing.T) {
		stolen := *before
		require.ErrorIs(t, q.UpdateWebhookSubscription(ctx, scopedProject(testutil.ID("subscription-thief")), &stolen), store.ErrWebhookSubscriptionNotFound)
	})
	t.Run("a second active subscription of the URL is refused", func(t *testing.T) {
		require.NoError(t, q.CreateWebhookSubscription(ctx, newConfigSubscription(projectID, sub.WebhookURL, true)))
		again := *before
		require.ErrorIs(t, q.UpdateWebhookSubscription(ctx, scope, &again), store.ErrWebhookSubscriptionDuplicate)
	})
	t.Run("waits for an apply", func(t *testing.T) {
		requireConfigWriteWaits(t, q, scope, func(ctx context.Context) error { return q.UpdateWebhookSubscription(ctx, scope, before) })
	})
}

func TestSetEnvironmentVariables_BUN057(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("variables-set")
	scope := scopedProject(projectID)
	env := &domain.Environment{ProjectID: projectID, Name: "qa", Slug: "qa", Variables: map[string]string{"KEPT": "kept", "CHANGED": "old"}}
	require.NoError(t, q.CreateEnvironment(ctx, scope, env))
	variables := func() map[string]string {
		got, err := q.GetResolvedEnvironmentVariables(ctx, scope, env.ID)
		require.NoError(t, err)
		return got
	}

	require.NoError(t, q.SetEnvironmentVariables(ctx, scope, env, map[string]string{"CHANGED": "new", "ADDED": "added"}))
	assert.Equal(t, map[string]string{"KEPT": "kept", "CHANGED": "new", "ADDED": "added"}, variables())

	t.Run("BUN-056 another project cannot change them", func(t *testing.T) {
		other := scopedProject(testutil.ID("variables-thief"))
		stolen := *env
		require.Error(t, q.SetEnvironmentVariables(ctx, other, &stolen, map[string]string{"KEPT": "stolen"}))
		stolen.ProjectID = testutil.ID("variables-thief")
		require.ErrorIs(t, q.SetEnvironmentVariables(ctx, other, &stolen, map[string]string{"KEPT": "stolen"}), store.ErrEnvironmentNotFound)
		assert.Equal(t, "kept", variables()["KEPT"])
	})
	t.Run("waits for an apply", func(t *testing.T) {
		requireConfigWriteWaits(t, q, scope, func(ctx context.Context) error {
			return q.SetEnvironmentVariables(ctx, scope, env, map[string]string{"ADDED": "again"})
		})
	})
}

func requireConfigWriteWaits(t *testing.T, q *store.Queries, scope store.ProjectScope, write func(context.Context) error) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, q.RunInTx(ctx, func(txCtx context.Context, tx *store.Queries) error {
		require.NoError(t, tx.LockProjectConfig(txCtx, scope))
		short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, write(short), context.DeadlineExceeded)
		return nil
	}))
}
