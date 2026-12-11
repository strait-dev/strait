//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// assertEnvironment checks that the project has rows in table and that every one
// of them is in want, "" meaning the whole project.
func assertEnvironment(t *testing.T, ctx context.Context, table, projectID, want string) {
	t.Helper()
	var rows, other int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE environment_id IS DISTINCT FROM NULLIF($2, '')::uuid)
		FROM `+pgx.Identifier{table}.Sanitize()+` WHERE project_id = $1`, projectID, want).Scan(&rows, &other))
	assert.Positive(t, rows, "%s has no row to check", table)
	assert.Zero(t, other, "%s has rows outside environment %q", table, want)
}

// TestRowsTakeTheirEnvironment drives the write paths of every environment-level
// table with a job, pipeline and caller of one environment.
func TestRowsTakeTheirEnvironment(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := store.New(testDB.Pool)

	projectID := newID()
	project := scopedProject(projectID)
	system := store.NewSystemScope("test")
	staging := mustEnvironmentScope(t, ctx, q, project, "staging")
	env := staging.EnvironmentID()
	bound := store.ContextWithCallerEnvironment(ctx, env)

	check := func(t *testing.T, tables ...string) {
		t.Helper()
		for _, table := range tables {
			assertEnvironment(t, ctx, table, projectID, env)
		}
	}

	job := baseJob(newID(), projectID)
	job.EnvironmentID = env
	job.RunTimeoutSecs = 600
	job.OnCompleteTriggerJob = "next"
	require.NoError(t, q.CreateJob(ctx, job))

	run := baseRun(job, newID())
	deadline := time.Now().Add(time.Hour)
	run.DeadlineAt = &deadline
	require.NoError(t, q.CreateRun(ctx, run))

	t.Run("DB-050 a schedule takes the job's environment", func(t *testing.T) {
		check(t, "schedules")
	})
	t.Run("DB-050 the rows of a run take the run's environment", func(t *testing.T) {
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{ID: "w-1", ProjectID: projectID, EnvironmentID: env, QueueName: "default", Status: domain.WorkerStatusActive}))
		require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
			ID: newID(), WorkerID: "w-1", RunID: run.ID, ProjectID: projectID, Attempt: 1,
			Status: domain.WorkerTaskStatusAssigned,
		}))
		require.NoError(t, q.OpenCostHold(ctx, project, domain.CostHold{RunID: run.ID, JobID: job.ID, BudgetIDs: []string{newID()}, Reason: "r"}))
		require.NoError(t, q.ReserveRunCost(ctx, project, domain.CostReservation{
			RunID: run.ID, JobID: job.ID, ClaimGeneration: 1, AmountMicroUSD: 10,
		}, "charge-"+run.ID))
		check(t, "run_attempts", "worker_tasks", "cost_holds", "cost_reservations", "timers")

		_, err := q.SettleCost(ctx, project, domain.CostCharge{
			Key: "extra-" + run.ID, RunID: run.ID, AmountMicroUSD: 5, KeepReservation: true,
			ExecutionMode: string(domain.ExecutionModeHTTP), At: time.Now(),
		})
		require.NoError(t, err)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		_, err = q.EnqueueRunWebhook(ctx, job, &domain.JobRun{ID: run.ID, JobID: job.ID, ProjectID: projectID, Status: domain.RunStateCompleted}, 3)
		require.NoError(t, err)
		require.NoError(t, q.CreateWebhookDelivery(ctx, &domain.WebhookDelivery{RunID: run.ID, WebhookURL: "https://example.com", Status: "pending"}))
		require.NoError(t, q.CreateWebhookDelivery(ctx, &domain.WebhookDelivery{JobID: job.ID, WebhookURL: "https://example.com", Status: "pending"}))
		check(t, "billing_cost_events", "run_chains", "webhook_deliveries", "runs")
	})
	t.Run("DB-050 the cost of a finished run takes the run's environment", func(t *testing.T) {
		finish := func(reserve bool) string {
			finished := baseRun(job, newID())
			require.NoError(t, q.CreateRun(ctx, finished))
			require.NoError(t, q.UpdateRunStatus(ctx, finished.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
			testutil.MustRecordCall(t, ctx, q, finished)
			if reserve {
				require.NoError(t, q.ReserveRunCost(ctx, project, domain.CostReservation{
					RunID: finished.ID, JobID: job.ID, ClaimGeneration: 1, AmountMicroUSD: 10,
				}, "charge-"+finished.ID))
			}
			require.NoError(t, q.UpdateRunStatus(ctx, finished.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
			return finished.ID
		}
		ledgered, owed := finish(false), finish(true)
		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM billing_cost_events WHERE run_id = $1)
			+ (SELECT count(*) FROM run_cost_owed WHERE run_id = $2)`, ledgered, owed).Scan(&rows))
		require.Equal(t, 2, rows, "one run ledgered by its move, one left as a debt")
		check(t, "billing_cost_events", "run_cost_owed")
	})
	t.Run("DB-050 the rows of a job take the job's environment", func(t *testing.T) {
		require.NoError(t, q.InsertBatchBufferItem(ctx, &domain.BatchBufferItem{JobID: job.ID, ProjectID: projectID, Payload: []byte(`{}`), TriggeredBy: "manual"}))
		require.NoError(t, q.CreateBatchOperation(ctx, &domain.BatchOperation{ID: newID(), ProjectID: projectID, JobID: job.ID, ItemCount: 1}))
		require.NoError(t, q.UpsertDebouncePending(ctx, &domain.DebouncePending{JobID: job.ID, ProjectID: projectID, DebounceKey: "a", FireAt: deadline, TriggeredBy: "manual"}))
		_, err := q.InsertDebouncePendingIfAbsent(ctx, &domain.DebouncePending{JobID: job.ID, ProjectID: projectID, DebounceKey: "b", FireAt: deadline, TriggeredBy: "manual"})
		require.NoError(t, err)
		require.NoError(t, q.UpsertJobMemory(ctx, project, &domain.JobMemory{JobID: job.ID, ProjectID: projectID, MemoryKey: "k", Value: []byte(`1`)}))
		require.NoError(t, q.CreateJobSLO(ctx, &domain.JobSLO{ID: newID(), JobID: job.ID, ProjectID: projectID, Metric: "success_rate", Target: 0.9, WindowHours: 24}))
		require.NoError(t, q.AggregateHourlyStats(ctx, time.Now()))
		duration := time.Second
		require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{{
			ProjectID: projectID, JobID: job.ID, CreatedAt: time.Now(), State: domain.RunStateCompleted, Duration: &duration,
		}}))
		check(t, "batch_buffer", "batch_operations", "debounce_pending", "job_memory", "job_slos", "job_stats_hourly", "run_stats", "job_versions")

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		entries := []queue.OutboxEntry{{ProjectID: projectID, JobID: job.ID}}
		require.NoError(t, queue.WriteOutboxInTx(ctx, tx, entries))
		require.NoError(t, tx.Commit(ctx))
		check(t, "enqueue_outbox")
		require.NoError(t, q.MarkOutboxConsumed(ctx, []string{entries[0].ID}))
		_, err = q.ArchiveConsumedOutboxBatch(ctx, -time.Hour, 10)
		require.NoError(t, err)
		check(t, "enqueue_outbox_history")

		versioned := *job
		versioned.MaxAttempts = 9
		require.NoError(t, q.UpdateJob(ctx, project, &versioned))
		require.NoError(t, q.CreateJobCanary(ctx, project, &domain.CanaryDeployment{
			JobID: job.ID, SourceVersion: 1, TargetVersion: versioned.Version, TrafficPct: 10,
		}))
		check(t, "canary_deployments")
	})
	t.Run("DB-050 what a bound caller creates takes the caller's environment", func(t *testing.T) {
		channel := &domain.NotificationChannel{ProjectID: projectID, ChannelType: "webhook", Name: "c", Config: []byte(`{}`), Enabled: true}
		require.NoError(t, q.CreateNotificationChannel(bound, channel))
		require.NoError(t, q.CreateNotificationDelivery(ctx, &domain.NotificationDelivery{ChannelID: channel.ID, ProjectID: projectID, EventType: "run.completed", Payload: []byte(`{}`), Status: "pending"}))
		require.NoError(t, q.CreateWebhookSubscription(bound, &domain.WebhookSubscription{ProjectID: projectID, WebhookURL: "https://example.com/sub", Secret: "s", Active: true, EventTypes: []string{"run.completed"}}))
		require.NoError(t, q.CreateLogDrain(bound, &domain.LogDrain{ID: newID(), ProjectID: projectID, Name: "d", DrainType: "http", EndpointURL: "https://example.com", AuthType: "none", Enabled: true}))
		require.NoError(t, q.CreateOutboxLogDrainRuns(ctx, system, []store.OutboxLogDrainRun{{ProjectID: projectID, RunID: run.ID}}))
		require.NoError(t, q.CreateDeploymentVersion(bound, &domain.DeploymentVersion{ProjectID: projectID, Environment: "staging", Runtime: "node", ArtifactURI: "a", Status: domain.DeploymentVersionStatus("draft"), Strategy: domain.DeploymentStrategyDirect}))
		check(t, "workers", "notification_channels", "notification_deliveries", "webhook_subscriptions",
			"log_drains", "log_drain_feed", "log_drain_cursors", "deployment_versions")

		require.NoError(t, q.RecordDeadExport(ctx, project, store.OutboxEvent{ID: newID(), EnvironmentID: env, Topic: "run.created", Payload: []byte(`{}`)}, "refused"))
		check(t, "event_export_dead")
	})
	t.Run("DB-050 the rows of a pipeline take the pipeline's environment", func(t *testing.T) {
		wf := testutil.BuildWorkflow(&testutil.WorkflowOpts{ProjectID: &projectID})
		wf.Cron = "*/5 * * * *"
		require.NoError(t, q.CreateWorkflow(bound, wf))
		require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
		_, err := q.GetOrCreateWorkflowSnapshot(ctx, wf, nil)
		require.NoError(t, err)
		require.NoError(t, q.CreateCanaryDeployment(ctx, &domain.CanaryDeployment{
			WorkflowID: wf.ID, ProjectID: projectID, SourceVersion: 1, TargetVersion: 2, Status: string(domain.CanaryActive),
		}))

		expires := time.Now().Add(time.Hour)
		wfRun := testutil.BuildWorkflowRun(wf.ID, &testutil.WorkflowRunOpts{ProjectID: &projectID})
		wfRun.WorkflowVersion = wf.Version
		wfRun.ExpiresAt = &expires
		require.NoError(t, q.CreateWorkflowRun(ctx, wfRun))
		check(t, "workflows", "workflow_versions", "workflow_snapshots", "workflow_runs", "canary_deployments", "schedules", "timers")

		letter, err := q.DeadLetterTimer(ctx, store.TimerWorkflowTimeout, wfRun.ID, "broke")
		require.NoError(t, err)
		require.NotNil(t, letter)
		check(t, "workflow_dead_letters")
		_, err = q.ReplayWorkflowDeadLetter(ctx, project, letter.ID)
		require.NoError(t, err)
		check(t, "timers")
	})
	t.Run("DB-050 a job moved to another environment takes its own rows with it", func(t *testing.T) {
		production := mustEnvironmentScope(t, ctx, q, project, "production")
		current, err := q.GetJob(ctx, job.ID)
		require.NoError(t, err)
		current.EnvironmentID = production.EnvironmentID()
		require.NoError(t, q.UpdateJob(ctx, project, current))

		for _, table := range []string{"batch_buffer", "batch_operations", "debounce_pending", "enqueue_outbox_history", "job_memory", "job_slos", "job_stats_hourly", "run_stats"} {
			assertEnvironment(t, ctx, table, projectID, production.EnvironmentID())
		}
		var scheduled, ran string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT environment_id::text FROM schedules WHERE target_id = $1`, job.ID).Scan(&scheduled))
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT environment_id::text FROM run_attempts WHERE run_id = $1`, run.ID).Scan(&ran))
		assert.Equal(t, production.EnvironmentID(), scheduled)
		assert.Equal(t, env, ran, "a run keeps the environment it was created in")
	})
}
