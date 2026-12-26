//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestCountCronJobsByOrg(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-count-cron-" + newID()
	projectID := testutil.ID("proj-count-cron-" + newID())
	otherOrgID := "org-count-cron-other-" + newID()
	otherProjectID := testutil.ID("proj-count-cron-other-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P1",
	}))
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: otherProjectID,

		OrgID: otherOrgID,

		Name: "P2",
	}))

	// Create projects in each org.

	// No cron jobs yet.
	count, err := q.CountCronJobsByOrg(ctx, orgID)
	require.NoError(t, err)
	require.Equal(t, 0, count)

	// Create two cron jobs in our org.
	for range 2 {
		job := baseJob(newID(), projectID)
		job.Cron = "*/5 * * * *"
		require.NoError(t, q.CreateJob(ctx,
			job))
	}

	// Create a non-cron job in our org.
	noCron := baseJob(newID(), projectID)
	noCron.Cron = ""
	require.NoError(t, q.CreateJob(ctx,
		noCron))

	// Create a cron pipeline in our org. Scheduled pipeline runs consume the
	// same plan quota as scheduled jobs.
	pipeline := &domain.Pipeline{
		ID:        newID(),
		ProjectID: projectID,
		Name:      "scheduled pipeline",
		Slug:      "scheduled-pipeline",
		Enabled:   true,
		Cron:      "15 * * * *",
		Version:   1,
	}
	require.NoError(t, q.CreatePipeline(ctx, pipeline))

	// A schedule of its own beside the cron of a job, and one of a workflow that is paused.
	scope := scopedProject(projectID)
	targets := scheduleTargets(t, ctx, q, scope)
	own := &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: targets[domain.ScheduleTargetJob], Name: "own", Cron: "@daily"}
	require.NoError(t, q.CreateSchedule(ctx, scope, own))
	paused := &domain.Schedule{TargetKind: domain.ScheduleTargetWorkflow, TargetID: targets[domain.ScheduleTargetWorkflow], Name: "paused", Cron: "@daily"}
	require.NoError(t, q.CreateSchedule(ctx, scope, paused))
	_, err = q.PauseSchedule(ctx, scope, paused.ID, "")
	require.NoError(t, err)

	// Create a cron job in the other org.
	otherJob := baseJob(newID(), otherProjectID)
	otherJob.Cron = "0 * * * *"
	require.NoError(t, q.CreateJob(ctx,
		otherJob,
	))

	count, err = q.CountCronJobsByOrg(ctx, orgID)
	require.NoError(t, err)
	require.Equal(t, 5, count)

	// Other org has its own count.
	otherCount, err := q.CountCronJobsByOrg(ctx, otherOrgID)
	require.NoError(t, err)
	require.Equal(t, 1, otherCount)
}

func TestCountEnvironmentsByProject(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-count-envs-" + newID())
	otherProjectID := testutil.ID("proj-count-envs-other-" + newID())

	// No environments yet.
	count, err := q.CountEnvironmentsByProject(ctx, projectID)
	require.NoError(t, err)
	require.Equal(t, 0, count)

	// Create two environments in our project.
	for i := range 2 {
		env := &domain.Environment{
			ProjectID: projectID,
			Name:      "env-" + newID(),
			Slug:      "env-slug-" + newID(),
		}
		_ = i
		require.NoError(t, q.CreateEnvironment(ctx,
			scopedProject(env.ProjectID), env))
	}

	// Create one in another project.
	otherEnv := &domain.Environment{
		ProjectID: otherProjectID,
		Name:      "other-env",
		Slug:      "other-env-slug",
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(otherEnv.ProjectID), otherEnv))

	count, err = q.CountEnvironmentsByProject(ctx, projectID)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestCountWebhookSubscriptionsByProject(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-count-ws-" + newID())
	otherProjectID := testutil.ID("proj-count-ws-other-" + newID())

	// No subscriptions yet.
	count, err := q.CountWebhookSubscriptionsByProject(ctx, projectID)
	require.NoError(t, err)
	require.Equal(t, 0, count)

	// Create two active subscriptions.
	for range 2 {
		sub := &domain.WebhookSubscription{
			ProjectID:  projectID,
			WebhookURL: "https://example.com/hook-" + newID(),
			EventTypes: []string{"run.completed"},
			Secret:     "secret",
			Active:     true,
		}
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))
	}

	// Create an inactive subscription in our project (should not count).
	inactive := &domain.WebhookSubscription{
		ProjectID:  projectID,
		WebhookURL: "https://example.com/inactive",
		EventTypes: []string{"run.failed"},
		Secret:     "secret",
		Active:     false,
	}
	require.NoError(t, q.CreateWebhookSubscription(ctx, inactive))

	// Create one in another project.
	otherSub := &domain.WebhookSubscription{
		ProjectID:  otherProjectID,
		WebhookURL: "https://example.com/other",
		EventTypes: []string{"run.completed"},
		Secret:     "secret",
		Active:     true,
	}
	require.NoError(t, q.CreateWebhookSubscription(ctx, otherSub))

	count, err = q.CountWebhookSubscriptionsByProject(ctx, projectID)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestDeactivateExcessEnvironments(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-deactivate-envs-" + newID()
	projectID := testutil.ID("proj-deactivate-envs-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	// Create 5 environments.
	for range 5 {
		env := &domain.Environment{
			ProjectID: projectID,
			Name:      "env-" + newID(),
			Slug:      "env-slug-" + newID(),
		}
		require.NoError(t, q.CreateEnvironment(ctx,
			scopedProject(env.ProjectID), env))

		// Small sleep to ensure different created_at ordering.
		time.Sleep(5 * time.Millisecond)
	}

	// Keep only 3 -- should deactivate 2 oldest.
	deactivated, err := q.DeactivateExcessEnvironments(ctx, orgID, 3)
	require.NoError(t, err)
	require.EqualValues(t, 2, deactivated)

	// Counting should reflect only the remaining active ones.
	count, err := q.CountEnvironmentsByProject(ctx, projectID)
	require.NoError(t, err)
	require.Equal(t, 3, count)
}

func TestDeactivateExcessEnvironments_PreservesStandardEnvironments(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-deactivate-envs-standard-" + newID()
	projectID := testutil.ID("proj-deactivate-envs-standard-" + newID())
	_, err := q.ProvisionProject(ctx, &domain.Project{ID: projectID, OrgID: orgID, Name: "P"}, nil)
	require.NoError(t, err)

	standardBefore, err := q.ListEnvironments(ctx, scopedProject(projectID), 10, nil)
	require.NoError(t, err)

	standardIDs := map[string]bool{}
	for _, env := range standardBefore {
		if env.IsStandard {
			standardIDs[env.ID] = true
		}
	}
	require.Len(t, standardIDs,

		3)

	time.Sleep(5 * time.Millisecond)
	for range 5 {
		env := &domain.Environment{
			ProjectID: projectID,
			Name:      "custom-env-" + newID(),
			Slug:      "custom-env-slug-" + newID(),
		}
		require.NoError(t, q.CreateEnvironment(ctx,
			scopedProject(env.ProjectID), env))

		time.Sleep(5 * time.Millisecond)
	}

	deactivated, err := q.DeactivateExcessEnvironments(ctx, orgID, 2)
	require.NoError(t, err)
	require.EqualValues(t, 3, deactivated)

	remaining, err := q.ListEnvironments(ctx, scopedProject(projectID), 20, nil)
	require.NoError(t, err)

	var standardCount, customCount int
	for _, env := range remaining {
		if env.IsStandard {
			standardCount++
			require.True(t, standardIDs[env.ID])

			continue
		}
		customCount++
	}
	require.Equal(t, 3, standardCount)
	require.Equal(t, 2, customCount)
}

func TestDeactivateExcessCronJobs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-deactivate-cron-" + newID()
	projectID := testutil.ID("proj-deactivate-cron-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	// Create 4 cron jobs.
	for range 4 {
		job := baseJob(newID(), projectID)
		job.Cron = "*/5 * * * *"
		require.NoError(t, q.CreateJob(ctx,
			job))

		time.Sleep(5 * time.Millisecond)
	}

	// Keep only 2 -- should clear cron on 2 oldest.
	deactivated, err := q.DeactivateExcessCronJobs(ctx, orgID, 2)
	require.NoError(t, err)
	require.Len(t, deactivated,

		2)

	count, err := q.CountCronJobsByOrg(ctx, orgID)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestDeactivateExcessCronJobs_IncludesPipelines(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-deactivate-cron-pipelines-" + newID()
	projectID := testutil.ID("proj-deactivate-cron-pipelines-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	oldJob := baseJob(newID(), projectID)
	oldJob.Cron = "*/5 * * * *"
	require.NoError(t, q.CreateJob(ctx,
		oldJob))

	newJob := baseJob(newID(), projectID)
	newJob.Cron = "*/5 * * * *"
	require.NoError(t, q.CreateJob(ctx,
		newJob))

	oldPipeline := &domain.Pipeline{
		ID:        newID(),
		ProjectID: projectID,
		Name:      "old scheduled pipeline",
		Slug:      "old-scheduled-pipeline",
		Enabled:   true,
		Cron:      "0 * * * *",
		Version:   1,
	}
	require.NoError(t, q.CreatePipeline(ctx, oldPipeline))

	newPipeline := &domain.Pipeline{
		ID:        newID(),
		ProjectID: projectID,
		Name:      "new scheduled pipeline",
		Slug:      "new-scheduled-pipeline",
		Enabled:   true,
		Cron:      "15 * * * *",
		Version:   1,
	}
	require.NoError(t, q.CreatePipeline(ctx, newPipeline))

	oldSchedule := &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: newJob.ID, Name: "own", Cron: "@daily", Payload: json.RawMessage(`{}`)}
	require.NoError(t, q.CreateSchedule(ctx, scopedProject(projectID), oldSchedule))

	updates := []struct {
		id string
		at time.Time
	}{
		{id: oldJob.ID, at: base},
		{id: oldPipeline.ID, at: base.Add(time.Hour)},
		{id: oldSchedule.ID, at: base.Add(90 * time.Minute)},
		{id: newJob.ID, at: base.Add(2 * time.Hour)},
		{id: newPipeline.ID, at: base.Add(3 * time.Hour)},
	}
	for _, update := range updates {
		if _, err := testDB.Pool.Exec(ctx, "UPDATE schedules SET updated_at = $2 WHERE id = $1", update.id, update.at); err != nil {
			require.Failf(t, "test failure",

				"set updated_at for %s: %v", update.id, err)
		}
	}

	deactivated, err := q.DeactivateExcessCronJobs(ctx, orgID, 2)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{oldJob.ID, oldPipeline.ID, oldSchedule.ID}, deactivated)
	count, err := q.CountCronJobsByOrg(ctx, orgID)
	require.NoError(t, err)
	require.Equal(t, 2, count)

	assertCronCleared := func(table, id string, wantCleared bool) {
		t.Helper()
		var cron string
		require.NoError(t, testDB.
			Pool.QueryRow(ctx,
			"SELECT COALESCE(cron, '') FROM "+
				table+" WHERE id = $1",

			id).Scan(&cron))
		require.Equal(t, wantCleared,

			cron ==
				"")
	}
	assertCronCleared("jobs", oldJob.ID, true)
	assertCronCleared("pipelines", oldPipeline.ID, true)
	assertCronCleared("jobs", newJob.ID, false)
	assertCronCleared("pipelines", newPipeline.ID, false)
}

func TestDeactivateExcessWebhookSubscriptions(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-deactivate-ws-" + newID()
	projectID := testutil.ID("proj-deactivate-ws-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	// Create 4 active webhook subscriptions.
	for i := range 4 {
		sub := &domain.WebhookSubscription{
			ProjectID:  projectID,
			WebhookURL: "https://example.com/hook-" + newID(),
			EventTypes: []string{"run.completed"},
			Secret:     "secret",
			Active:     true,
		}
		_ = i
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))

		time.Sleep(5 * time.Millisecond)
	}

	// Keep only 2.
	deactivated, err := q.DeactivateExcessWebhookSubscriptions(ctx, orgID, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, deactivated)

	count, err := q.CountWebhookSubscriptionsByProject(ctx, projectID)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestDeactivateExcessLogDrains_DisablesOldest(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-log-drain-trim-" + newID()
	projectID := testutil.ID("proj-log-drain-trim-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	baseTime := time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)
	ids := make([]string, 4)
	for i := range ids {
		ids[i] = testutil.ID("drain-trim-" + newID())
		drain := &domain.LogDrain{
			ID:          ids[i],
			ProjectID:   projectID,
			Name:        "drain",
			DrainType:   "http",
			EndpointURL: "https://example.com/logs",
			AuthType:    "none",
			Enabled:     true,
		}
		require.NoError(t, q.CreateLogDrain(ctx, drain))

		if _, err := testDB.Pool.Exec(ctx, `
			UPDATE log_drains
			SET created_at = $2, updated_at = $2
			WHERE id = $1
		`, ids[i], baseTime.Add(time.Duration(i)*time.Minute)); err != nil {
			require.Failf(t, "test failure",

				"set log drain created_at(%d): %v", i, err)
		}
	}

	deactivated, err := q.DeactivateExcessLogDrains(ctx, orgID, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, deactivated)

	for i, id := range ids {
		var enabled bool
		require.NoError(t, testDB.
			Pool.QueryRow(ctx,
			`SELECT enabled FROM log_drains WHERE id = $1`,

			id).Scan(&enabled))

		wantEnabled := i >= 2
		require.Equal(t, wantEnabled,

			enabled,
		)
	}
}

func TestDeactivateExcessNotificationChannelsByProject_DisablesOldest(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-notification-trim-" + newID()
	projectID := testutil.ID("proj-notification-trim-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	baseTime := time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)
	ids := make([]string, 4)
	for i := range ids {
		ids[i] = testutil.ID("notification-trim-" + newID())
		channel := &domain.NotificationChannel{
			ID:          ids[i],
			ProjectID:   projectID,
			ChannelType: domain.ChannelTypeWebhook,
			Name:        "ops",
			Config:      []byte(`{"url":"https://example.com/hooks/ops"}`),
			Enabled:     true,
		}
		require.NoError(t, q.CreateNotificationChannel(ctx, channel))

		if _, err := testDB.Pool.Exec(ctx, `
			UPDATE notification_channels
			SET created_at = $2, updated_at = $2
			WHERE id = $1
		`, ids[i], baseTime.Add(time.Duration(i)*time.Minute)); err != nil {
			require.Failf(t, "test failure",

				"set notification channel created_at(%d): %v", i, err)
		}
	}

	deactivated, err := q.DeactivateExcessNotificationChannelsByProject(ctx, projectID, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, deactivated)

	for i, id := range ids {
		var enabled bool
		require.NoError(t, testDB.
			Pool.QueryRow(ctx,
			`SELECT enabled FROM notification_channels WHERE id = $1`,

			id).Scan(&enabled))

		wantEnabled := i >= 2
		require.Equal(t, wantEnabled,

			enabled,
		)
	}
}

func TestDeactivateExcessWebhookSubscriptions_DisablesOldest(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orgID := "org-webhook-trim-" + newID()
	projectID := testutil.ID("proj-webhook-trim-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: orgID, Name: "P",
	}))

	baseTime := time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)
	ids := make([]string, 4)
	for i := range ids {
		ids[i] = testutil.ID("webhook-trim-" + newID())
		sub := &domain.WebhookSubscription{
			ID:         ids[i],
			ProjectID:  projectID,
			WebhookURL: "https://example.com/hook-" + newID(),
			EventTypes: []string{"run.completed"},
			Secret:     "secret",
			Active:     true,
		}
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))

		if _, err := testDB.Pool.Exec(ctx, `
			UPDATE webhook_subscriptions
			SET created_at = $2
			WHERE id = $1
		`, ids[i], baseTime.Add(time.Duration(i)*time.Minute)); err != nil {
			require.Failf(t, "test failure",

				"set webhook subscription created_at(%d): %v", i, err)
		}
	}

	deactivated, err := q.DeactivateExcessWebhookSubscriptions(ctx, orgID, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, deactivated)

	for i, id := range ids {
		var active bool
		require.NoError(t, testDB.
			Pool.QueryRow(ctx,
			`SELECT active FROM webhook_subscriptions WHERE id = $1`,

			id).Scan(&active))

		wantActive := i >= 2
		require.Equal(t, wantActive,

			active,
		)
	}
}
