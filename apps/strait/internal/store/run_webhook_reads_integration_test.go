//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A subscription keeps the kinds of run it asks for through every write and read, and a write that does not know them
// leaves them.
func TestREST583_ASubscriptionKeepsTheKindsItNames(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	project := newID()
	scope := scopedProject(project)
	system := store.NewSystemScope("test")
	create := func(url string, kinds []domain.RunKind, topLevel bool) *domain.WebhookSubscription {
		sub := &domain.WebhookSubscription{
			ProjectID: project, WebhookURL: url, EventTypes: []string{domain.WebhookEventRunCompleted}, Secret: "s", Active: true,
			Kinds: kinds, TopLevelOnly: topLevel,
		}
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))
		return sub
	}
	narrow := create("https://narrow.example.com", []domain.RunKind{domain.RunKindPipeline, domain.RunKindJob, domain.RunKindPipeline}, true)
	wide := create("https://wide.example.com", nil, false)
	want := []domain.RunKind{domain.RunKindJob, domain.RunKindPipeline}

	stored := func(id string) *domain.WebhookSubscription {
		got, err := q.GetWebhookSubscriptionScoped(ctx, scope, id)
		require.NoError(t, err)
		return got
	}
	got := stored(narrow.ID)
	assert.ElementsMatch(t, want, got.Kinds)
	assert.True(t, got.TopLevelOnly)
	assert.Empty(t, stored(wide.ID).Kinds)
	assert.False(t, stored(wide.ID).TopLevelOnly)

	page, err := q.ListWebhookSubscriptionsPage(ctx, scope, 10, nil)
	require.NoError(t, err)
	require.Len(t, page, 2)
	for _, sub := range page {
		assert.Equal(t, sub.ID == narrow.ID, sub.TopLevelOnly)
		assert.Len(t, sub.Kinds, len(stored(sub.ID).Kinds))
	}

	filters, err := q.ListSubscriptionFilters(ctx, system, []string{narrow.ID, wide.ID})
	require.NoError(t, err)
	require.Len(t, filters, 1, "a subscription that takes everything has no filter")
	assert.ElementsMatch(t, want, filters[narrow.ID].Kinds)
	assert.True(t, filters[narrow.ID].TopLevelOnly)

	bundle := *narrow
	bundle.Kinds, bundle.TopLevelOnly, bundle.EventTypes = nil, false, []string{domain.WebhookEventRunFailed}
	require.NoError(t, q.UpdateWebhookSubscription(ctx, scope, &bundle))
	got = stored(narrow.ID)
	assert.Equal(t, []string{domain.WebhookEventRunFailed}, got.EventTypes)
	assert.ElementsMatch(t, want, got.Kinds, "a bundle does not name the kinds")
	assert.True(t, got.TopLevelOnly)

	require.NoError(t, q.ChangeWebhookSubscription(ctx, scope, &bundle))
	got = stored(narrow.ID)
	assert.Empty(t, got.Kinds)
	assert.False(t, got.TopLevelOnly)

	bundle.Kinds = []domain.RunKind{"cron"}
	require.Error(t, q.ChangeWebhookSubscription(ctx, scope, &bundle), "an unknown kind")
	for _, name := range []string{"pipeline.completed", "pipeline.failed", "workflow_run.version_held"} {
		old := *wide
		old.EventTypes = []string{name}
		require.Error(t, q.ChangeWebhookSubscription(ctx, scope, &old), name)
		assert.NotContains(t, domain.SubscribableWebhookEventTypes(), name)
	}
}

// What a webhook says of a run: its kind, its target, its version and the run that started it, if any.
func TestREST583_TheFactsOfARunNameWhoStartedIt(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	f := newVersionFixture(t, domain.VersionGoneHold, "v1")
	cleaned, cleanup := f.start("v1"), f.start("v1")
	_, err := testDB.Pool.Exec(ctx, `INSERT INTO workflow_cleanups (parent_run_id, cleanup_run_id, project_id) VALUES ($1, $2, $3)`,
		cleaned.id, cleanup.id, f.project)
	require.NoError(t, err)

	other := newID()
	pipeline, pipelineRun, step := mustCreatePipelineStepFixture(t, ctx, q, other, domain.StepRunning)
	job := mustCreateJob(t, ctx, q, other)
	top := mustCreateRun(t, ctx, q, job)
	child := mustCreateRun(t, ctx, q, job)
	_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, child.ID, top.ID)
	require.NoError(t, err)
	stepRun := mustCreateRun(t, ctx, q, job)
	_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET pipeline_step_run_id = $2 WHERE id = $1`, stepRun.ID, step.ID)
	require.NoError(t, err)

	facts, err := q.ListRunFacts(ctx, store.NewSystemScope("test"),
		[]string{cleaned.id, cleanup.id, pipelineRun.ID, top.ID, child.ID, stepRun.ID, newID(), "not-a-uuid", ""})
	require.NoError(t, err)
	require.Len(t, facts, 6, "a run that is gone has no facts")
	workflow := store.RunFacts{ProjectID: f.project, Kind: domain.RunKindWorkflow, TargetID: f.workflow, VersionID: f.versions["v1"]}
	assert.Equal(t, workflow, facts[cleaned.id])
	workflow.ParentRunID = cleaned.id
	assert.Equal(t, workflow, facts[cleanup.id])
	assert.Equal(t, domain.RunKindPipeline, facts[pipelineRun.ID].Kind)
	assert.Equal(t, pipeline.ID, facts[pipelineRun.ID].TargetID)
	assert.Equal(t, other, facts[pipelineRun.ID].ProjectID)
	assert.Empty(t, facts[pipelineRun.ID].ParentRunID)
	assert.Equal(t, domain.RunKindJob, facts[top.ID].Kind)
	assert.Equal(t, job.ID, facts[top.ID].TargetID)
	assert.Empty(t, facts[top.ID].ParentRunID)
	assert.Equal(t, top.ID, facts[child.ID].ParentRunID)
	assert.Equal(t, pipelineRun.ID, facts[stepRun.ID].ParentRunID)
}

// A stored subscription gets the new event names once and keeps the runs it heard of. The way back gives the old ones.
func TestREST583_StoredSubscriptionsGetTheNewEventNames(t *testing.T) {
	ctx := context.Background()
	pool, connStr := blankDatabase(t)
	version, _ := testutil.MigrationNamed(t, "run_webhooks")
	require.NoError(t, store.RunMigrations(ctx,
		migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, version-1))))
	cases := []struct {
		old, want, kinds, back []string
	}{
		{old: []string{"run.completed", "run.failed"}, want: []string{"run.completed", "run.failed"}, kinds: []string{"job", "workflow"}},
		{old: []string{"pipeline.completed"}, want: []string{"run.completed"}, kinds: []string{"pipeline"}},
		{old: []string{"pipeline.failed", "cleanup.failed"}, want: []string{"run.failed", "run.timed_out", "run.canceled", "cleanup.failed"}, kinds: []string{"pipeline"}},
		{
			old: []string{"run.failed", "pipeline.failed"}, want: []string{"run.failed", "run.timed_out", "run.canceled"},
			back: []string{"run.failed", "pipeline.failed", "run.timed_out", "run.canceled"},
		},
		{old: []string{"workflow_run.version_held"}, want: []string{"run.version_held"}, kinds: []string{"job", "workflow"}},
		{old: []string{"*"}, want: []string{"*"}},
		{old: []string{"approval.requested"}, want: []string{"approval.requested"}},
	}
	ids := make([]string, len(cases))
	project := uuid.NewString()
	for i, tc := range cases {
		ids[i] = uuid.NewString()
		_, err := pool.Exec(ctx, `INSERT INTO webhook_subscriptions (id, project_id, webhook_url, event_types, secret)
			VALUES ($1, $2, 'https://example.com/' || $1::uuid::text, $3, 's')`, ids[i], project, tc.old)
		require.NoError(t, err)
	}

	require.NoError(t, store.RunMigrations(ctx,
		migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, version))))
	for i, tc := range cases {
		var types, kinds []string
		var topLevel bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT event_types, kinds, top_level_only FROM webhook_subscriptions WHERE id = $1`, ids[i]).
			Scan(&types, &kinds, &topLevel))
		assert.Equal(t, tc.want, types, "%v", tc.old)
		assert.Equal(t, tc.kinds, kinds, "%v", tc.old)
		assert.False(t, topLevel)
	}
	_, err := pool.Exec(ctx, `UPDATE webhook_subscriptions SET event_types = '{pipeline.completed}' WHERE id = $1`, ids[0])
	require.ErrorContains(t, err, "webhook_subscriptions_event_types_check")

	_, err = pool.Exec(ctx, testutil.MigrationSQL(t, "run_webhooks", "down"))
	require.NoError(t, err)
	for i, tc := range cases {
		want := tc.old
		if tc.back != nil {
			want = tc.back
		}
		var types []string
		require.NoError(t, pool.QueryRow(ctx, `SELECT event_types FROM webhook_subscriptions WHERE id = $1`, ids[i]).Scan(&types))
		assert.Equal(t, want, types, "%v", tc.old)
	}
}
