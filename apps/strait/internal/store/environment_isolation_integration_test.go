//go:build integration

package store_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The harness reads the catalog for every table with an environment_id column.
// Each one is either driven below with a scope of another environment, or listed
// in environmentUnread with why no caller reads or writes it by environment. A
// new table in neither list fails the test.

// environmentRow is one row with every scoped statement the store offers on it.
// A nil operation means the store has none.
type environmentRow struct {
	get    func(ctx context.Context, scope store.TenantScope) (bool, error)
	lists  []func(ctx context.Context, scope store.TenantScope) (bool, error)
	writes map[string]func(ctx context.Context, scope store.TenantScope) error
	// where selects the row for the unchanged check, count how many rows the
	// writes could have added to.
	where string
	args  []any
}

// environmentCase writes a row pinned to environmentID, or one of the whole
// project when environmentID is "".
type environmentCase func(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow

// The key is the table, with the kind of its rows after it when a table has several.
var environmentDriven = map[string]environmentCase{
	"approvals":               environmentApproval,
	"batch_operations":        environmentBatchOperation,
	"deployment_versions":     environmentDeploymentVersion,
	"jobs":                    environmentJob,
	"notification_channels":   environmentNotificationChannel,
	"notification_deliveries": environmentNotificationDelivery,
	"runs":                    environmentRun,
	"webhook_deliveries":      environmentWebhookDelivery,
	"worker_tasks":            environmentWorkerTask,
	"workers":                 environmentWorker,
	"runs of pipelines":       environmentPipelineRun,
	"pipelines":               environmentPipeline,
	"schedules":               environmentSchedule,
}

var environmentUnread = map[string]string{
	// Their own statements filter on the environment, and their own isolation
	// tests drive them.
	"connections":            "event reads filter on the environment",
	"run_waits":              "event reads filter on the environment",
	"events":                 "a bound key also reads the events for every environment: TestREST586_EventsShowWhatCameInAndWhatItDid",
	"job_versions":           "read through the environment of the job",
	"secrets":                "secret reads filter on the environment",
	"api_keys":               "a bound key is refused a key of another environment",
	"trigger_keys":           "found only under a job or pipeline the caller was checked against",
	"record_entries":         "an environment-bound key is refused the Record",
	"workflows":              "registration reads and writes the workflows of the key's environment only",
	"worker_signing_secrets": "TestWorkerSigningSecret_AScopeHasItsOwn",
	"workflow_endpoints":     "registration and its secret reads filter on the environment",

	// Reached only under a workflow run, whose environment the call token or
	// the request was checked against.
	"workflow_versions":  "read under its workflow",
	"workflow_run_waits": "opened and resolved under the attempt of its run",
	"workflow_cleanups":  "read with its parent run, filtered on the environment",

	// Reached only under a job or pipeline whose environment the request was
	// checked against.
	"canary_deployments":   "read and written under its job or pipeline",
	"pipeline_versions":    "read under its pipeline",
	"pipeline_simulations": "read under its pipeline",
	"run_attempts":         "read under its run",
	"job_memory":           "read with the token of a run of the job",

	// The routes that read them refuse an environment-bound key.
	"billing_cost_events":    "usage and analytics are project-wide",
	"cost_holds":             "cost budgets and holds are project-wide",
	"cost_reservations":      "cost budgets and holds are project-wide",
	"approval_decisions":     "read and written with its approval",
	"approval_routes":        "approval routes are project-wide",
	"enqueue_outbox":         "no route reads it",
	"enqueue_outbox_history": "no route reads it",
	"run_stats":              "analytics is project-wide",
	"endpoint_health_scores": "endpoint gate",
	"pipeline_dead_letters":  "pipeline dead letters are project-wide",
	"webhook_subscriptions":  "subscriptions are project-wide",
	"log_drains":             "log drains are project-wide",
	"support_grants":         "only a caller bound to no environment makes, lists or revokes one",
	"log_drain_cursors":      "log drains are project-wide",
	"log_drain_feed":         "log drains are project-wide",

	// No request reads them: system loops write and drain them.
	"batch_buffer":      "system queue",
	"debounce_pending":  "system queue",
	"timers":            "system queue",
	"run_cost_owed":     "system queue",
	"run_parked":        "system queue",
	"run_slots":         "claim counters",
	"event_outbox":      "read by the event relay",
	"event_export_dead": "written by the event export",
	"job_slos":          "no route reads a job's objectives",
}

func TestEnvironmentIsolationHarness(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	rows, err := testDB.Pool.Query(ctx, `
		SELECT c.relname FROM pg_class c
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'environment_id' AND NOT a.attisdropped
		WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v') AND NOT c.relispartition
		ORDER BY 1`)
	require.NoError(t, err)
	var tables []string
	for rows.Next() {
		var table string
		require.NoError(t, rows.Scan(&table))
		tables = append(tables, table)
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, tables)

	driven := make(map[string]bool)
	for name := range environmentDriven {
		driven[environmentTable(name)] = true
	}
	t.Run("DB-050 every table with an environment is driven or explained", func(t *testing.T) {
		for _, table := range tables {
			_, unread := environmentUnread[table]
			assert.NotEqual(t, driven[table], unread, "table %s must be in exactly one of environmentDriven and environmentUnread", table)
		}
		for _, table := range slices.Concat(slices.Collect(maps.Keys(driven)), slices.Collect(maps.Keys(environmentUnread))) {
			assert.Contains(t, tables, table, "listed table has no environment_id column")
		}
	})

	projectID := newID()
	project := scopedProject(projectID)
	owner := mustEnvironmentScope(t, ctx, q, project, "staging")
	other := mustEnvironmentScope(t, ctx, q, project, "production")

	for _, table := range slices.Sorted(maps.Keys(environmentDriven)) {
		pinned := environmentDriven[table](t, ctx, q, projectID, owner.EnvironmentID())
		wide := environmentDriven[table](t, ctx, q, projectID, "")

		check := func(name string, read func(context.Context, store.TenantScope) (bool, error), wideRead func(context.Context, store.TenantScope) (bool, error)) {
			t.Run("DB-050 "+name+" "+table, func(t *testing.T) {
				for _, c := range []struct {
					who   string
					read  func(context.Context, store.TenantScope) (bool, error)
					scope store.TenantScope
					want  bool
				}{
					{"its environment", read, owner, true},
					{"the project", read, project, true},
					{"another environment", read, other, false},
					{"the project, of a project-wide row", wideRead, project, true},
					{"an environment, of a project-wide row", wideRead, owner, false},
				} {
					seen, err := c.read(ctx, c.scope)
					require.NoError(t, err, c.who)
					assert.Equal(t, c.want, seen, "seen by "+c.who)
				}
			})
		}
		if pinned.get != nil {
			check("get", pinned.get, wide.get)
		}
		for i, list := range pinned.lists {
			check("list "+string(rune('a'+i)), list, wide.lists[i])
		}

		for _, name := range slices.Sorted(maps.Keys(pinned.writes)) {
			t.Run("DB-050 "+name+" from outside its environment: "+table, func(t *testing.T) {
				for who, target := range map[string]struct {
					row   environmentRow
					scope store.Scope
				}{
					"another environment":                   {pinned, other},
					"an environment, on a project-wide row": {wide, owner},
				} {
					before := environmentSnapshot(t, ctx, table, projectID, target.row)
					require.NoError(t, target.row.writes[name](ctx, target.scope), who)
					assert.Equal(t, before, environmentSnapshot(t, ctx, table, projectID, target.row), who)
				}
			})
		}
	}
}

// environmentTable is the table a key of environmentDriven names.
func environmentTable(name string) string {
	table, _, _ := strings.Cut(name, " ")
	return table
}

// environmentSnapshot is the row and how many rows its project holds, so a write
// that changed it or added a copy shows.
func environmentSnapshot(t *testing.T, ctx context.Context, table, projectID string, row environmentRow) string {
	t.Helper()
	table = environmentTable(table)
	var snapshot string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT to_jsonb(x)::text FROM `+table+` x WHERE `+row.where, row.args...).Scan(&snapshot))
	var count int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM `+table+` WHERE project_id = $1`, projectID).Scan(&count))
	return snapshot + " " + string(rune('0'+count%10))
}

func environmentJobRow(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) *domain.Job {
	t.Helper()
	job := baseJob(newID(), projectID)
	job.EnvironmentID = environmentID
	require.NoError(t, q.CreateJob(ctx, job))
	return job
}

func environmentJob(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	job := environmentJobRow(t, ctx, q, projectID, environmentID)
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetJobScoped(ctx, scope, job.ID)
			return isolationSeen(err, store.ErrJobNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				var seen bool
				err := q.StreamJobsScoped(ctx, scope, func(j *domain.Job) error { seen = seen || j.ID == job.ID; return nil })
				return seen, err
			},
		},
		where: `id = $1`, args: []any{job.ID},
	}
}

func environmentRun(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	job := environmentJobRow(t, ctx, q, projectID, environmentID)
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetRunScoped(ctx, scope, run.ID)
			return isolationSeen(err, store.ErrRunNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				var seen bool
				err := q.StreamRunsScoped(ctx, scope, time.Now().Add(-time.Hour), time.Now().Add(time.Hour),
					func(r *domain.JobRun) error { seen = seen || r.ID == run.ID; return nil })
				return seen, err
			},
		},
		where: `id = $1`, args: []any{run.ID},
	}
}

func environmentSchedule(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	job := environmentJobRow(t, ctx, q, projectID, environmentID)
	schedule := &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: job.ID, Name: "nightly", Cron: "0 3 * * *", Payload: []byte("{}")}
	require.NoError(t, q.CreateSchedule(ctx, scopedProject(projectID), schedule))
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetSchedule(ctx, scope, schedule.ID)
			return isolationSeen(err, store.ErrScheduleNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListSchedules(ctx, scope, store.ScheduleFilter{}, 100, nil)
				return slices.ContainsFunc(listed, func(s domain.Schedule) bool { return s.ID == schedule.ID }), err
			},
		},
		writes: map[string]func(context.Context, store.TenantScope) error{
			"create": func(ctx context.Context, scope store.TenantScope) error {
				err := q.CreateSchedule(ctx, scope, &domain.Schedule{
					TargetKind: domain.ScheduleTargetJob, TargetID: job.ID, Name: "foreign", Cron: "@daily", Payload: []byte("{}"),
				})
				return isolationRefused(err, store.ErrScheduleTargetNotFound)
			},
			"update": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.UpdateSchedule(ctx, scope, schedule.ID, domain.ScheduleChange{Name: new("foreign")})
				return isolationRefused(err, store.ErrScheduleNotFound)
			},
			"pause": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.PauseSchedule(ctx, scope, schedule.ID, "foreign")
				return isolationRefused(err, store.ErrScheduleNotFound)
			},
			"resume": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.ResumeSchedule(ctx, scope, schedule.ID)
				return isolationRefused(err, store.ErrScheduleNotFound)
			},
			"delete": func(ctx context.Context, scope store.TenantScope) error {
				return isolationRefused(q.DeleteSchedule(ctx, scope, schedule.ID), store.ErrScheduleNotFound)
			},
		},
		where: `id = $1`, args: []any{schedule.ID},
	}
}

func environmentBatchOperation(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	job := environmentJobRow(t, ctx, q, projectID, environmentID)
	op := &domain.BatchOperation{ID: newID(), ProjectID: projectID, JobID: job.ID, ItemCount: 1}
	require.NoError(t, q.CreateBatchOperation(ctx, op))
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetBatchOperation(ctx, scope, op.ID)
			return isolationSeen(err, store.ErrBatchOperationNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListBatchOperations(ctx, scope, 100, nil)
				return slices.ContainsFunc(listed, func(o domain.BatchOperation) bool { return o.ID == op.ID }), err
			},
		},
		where: `id = $1`, args: []any{op.ID},
	}
}

func environmentDeploymentVersion(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	deployment := &domain.DeploymentVersion{
		ProjectID: projectID, Environment: "live-" + newID(), Runtime: "node", ArtifactURI: "s3://a",
	}
	require.NoError(t, q.CreateDeploymentVersion(store.ContextWithCallerEnvironment(ctx, environmentID), deployment))
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetDeploymentVersionScoped(ctx, scope, deployment.ID)
			return isolationSeen(err, store.ErrDeploymentVersionNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListDeploymentVersionsScoped(ctx, scope, deployment.Environment, 100, nil)
				return slices.ContainsFunc(listed, func(v domain.DeploymentVersion) bool { return v.ID == deployment.ID }), err
			},
		},
		writes: map[string]func(context.Context, store.TenantScope) error{
			"finalize": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.FinalizeDeploymentVersionScoped(ctx, scope, deployment.ID, "", "other")
				return isolationRefused(err, store.ErrDeploymentVersionNotFound)
			},
			"promote": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.PromoteDeploymentVersionScoped(ctx, scope, deployment.ID, deployment.Environment, "other")
				return isolationRefused(err, store.ErrDeploymentVersionNotFound)
			},
			"rollback": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.RollbackDeploymentVersionScoped(ctx, scope, deployment.ID, deployment.Environment, "other")
				return isolationRefused(err, store.ErrDeploymentVersionNotFound)
			},
		},
		where: `id = $1`, args: []any{deployment.ID},
	}
}

func environmentChannelRow(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) *domain.NotificationChannel {
	t.Helper()
	channel := &domain.NotificationChannel{ProjectID: projectID, ChannelType: "webhook", Name: "c-" + newID(), Config: []byte(`{}`), Enabled: true}
	require.NoError(t, q.CreateNotificationChannel(store.ContextWithCallerEnvironment(ctx, environmentID), channel))
	return channel
}

func environmentNotificationChannel(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	channel := environmentChannelRow(t, ctx, q, projectID, environmentID)
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetNotificationChannelScoped(ctx, scope, channel.ID)
			return isolationSeen(err, store.ErrNotificationChannelNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListNotificationChannelsScoped(ctx, scope)
				return slices.ContainsFunc(listed, func(c domain.NotificationChannel) bool { return c.ID == channel.ID }), err
			},
		},
		writes: map[string]func(context.Context, store.TenantScope) error{
			"update": func(ctx context.Context, scope store.TenantScope) error {
				changed := *channel
				changed.Name = "taken"
				return isolationRefused(q.UpdateNotificationChannelScoped(ctx, scope, &changed), store.ErrNotificationChannelNotFound)
			},
			"delete": func(ctx context.Context, scope store.TenantScope) error {
				return isolationRefused(q.DeleteNotificationChannelScoped(ctx, scope, channel.ID), store.ErrNotificationChannelNotFound)
			},
		},
		where: `id = $1`, args: []any{channel.ID},
	}
}

func environmentNotificationDelivery(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	channel := environmentChannelRow(t, ctx, q, projectID, environmentID)
	delivery := &domain.NotificationDelivery{
		ChannelID: channel.ID, ProjectID: projectID, EventType: "run.completed", Payload: []byte(`{}`), Status: "pending",
	}
	require.NoError(t, q.CreateNotificationDelivery(ctx, delivery))
	return environmentRow{
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListNotificationDeliveriesScoped(ctx, scope, 100, nil)
				return slices.ContainsFunc(listed, func(d domain.NotificationDelivery) bool { return d.ID == delivery.ID }), err
			},
		},
		where: `id = $1`, args: []any{delivery.ID},
	}
}

func environmentWebhookDelivery(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	job := environmentJobRow(t, ctx, q, projectID, environmentID)
	delivery := &domain.WebhookDelivery{JobID: job.ID, ProjectID: projectID, WebhookURL: "https://example.com", Status: domain.WebhookStatusDead}
	require.NoError(t, q.CreateWebhookDelivery(ctx, delivery))
	return environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetWebhookDeliveryScoped(ctx, scope, delivery.ID)
			return isolationSeen(err, store.ErrWebhookDeliveryNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListWebhookDeliveriesScoped(ctx, scope, "", 100, nil)
				return slices.ContainsFunc(listed, func(d domain.WebhookDelivery) bool { return d.ID == delivery.ID }), err
			},
		},
		writes: map[string]func(context.Context, store.TenantScope) error{
			"retry": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.RetryWebhookDeliveryScoped(ctx, scope, delivery.ID)
				return isolationRefused(err, store.ErrWebhookDeliveryNotFound)
			},
			"replay": func(ctx context.Context, scope store.TenantScope) error {
				_, err := q.ReplayWebhookDeliveryScoped(ctx, scope, delivery.ID)
				return isolationRefused(err, store.ErrWebhookDeliveryNotFound)
			},
		},
		where: `id = $1`, args: []any{delivery.ID},
	}
}

func environmentWorkerRow(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) *domain.Worker {
	t.Helper()
	worker := &domain.Worker{
		ID: "worker-" + newID(), ProjectID: projectID, EnvironmentID: environmentID, QueueName: "default", Status: domain.WorkerStatusActive,
	}
	require.NoError(t, q.RegisterWorker(ctx, worker))
	return worker
}

func environmentWorker(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	worker := environmentWorkerRow(t, ctx, q, projectID, environmentID)
	worker.StreamLease = time.Hour
	require.NoError(t, q.RegisterWorker(ctx, worker))
	row := environmentRow{
		get: func(ctx context.Context, scope store.TenantScope) (bool, error) {
			_, err := q.GetWorkerScoped(ctx, scope, worker.ID)
			return isolationSeen(err, store.ErrWorkerNotFound)
		},
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListWorkersScoped(ctx, scope, "", 100, 0)
				return slices.ContainsFunc(listed, func(w domain.Worker) bool { return w.ID == worker.ID }), err
			},
		},
		where: `id = $1`, args: []any{worker.ID},
	}
	// A stream bound to another environment cannot take the id of a live worker.
	row.writes = map[string]func(context.Context, store.TenantScope) error{
		"register": func(ctx context.Context, scope store.TenantScope) error {
			bound, ok := scope.(store.Scope)
			require.True(t, ok)
			taken := *worker
			taken.EnvironmentID, taken.QueueName = bound.EnvironmentID(), "taken"
			return isolationRefused(q.RegisterWorker(ctx, &taken), store.ErrWorkerIDInUse)
		},
	}
	return row
}

func environmentWorkerTask(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	job := environmentJobRow(t, ctx, q, projectID, environmentID)
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))
	worker := environmentWorkerRow(t, ctx, q, projectID, environmentID)
	task := &domain.WorkerTask{
		ID: newID(), WorkerID: worker.ID, RunID: run.ID, ProjectID: projectID, Attempt: 1, Status: domain.WorkerTaskStatusAssigned,
	}
	require.NoError(t, q.CreateWorkerTask(ctx, task))
	return environmentRow{
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListWorkerTasksByWorkerScoped(ctx, scope, worker.ID, "", 100, 0)
				return slices.ContainsFunc(listed, func(wt domain.WorkerTask) bool { return wt.ID == task.ID }), err
			},
		},
		where: `id = $1`, args: []any{task.ID},
	}
}

func environmentPipelineRow(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) *domain.Pipeline {
	t.Helper()
	wf := testutil.BuildPipeline(&testutil.PipelineOpts{ProjectID: &projectID})
	wf.Tags = map[string]string{"isolation": wf.ID}
	require.NoError(t, q.CreatePipeline(store.ContextWithCallerEnvironment(ctx, environmentID), wf))
	return wf
}

func environmentPipeline(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	wf := environmentPipelineRow(t, ctx, q, projectID, environmentID)
	is := func(w domain.Pipeline) bool { return w.ID == wf.ID }
	// A read by id is checked against the pipeline's environment by the access
	// module, so the store lists are what a scope filters.
	return environmentRow{
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListPipelinesScoped(ctx, scope, 100, nil)
				return slices.ContainsFunc(listed, is), err
			},
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListPipelinesByTagScoped(ctx, scope, "isolation", wf.ID, 100, nil)
				return slices.ContainsFunc(listed, is), err
			},
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				var seen bool
				err := q.StreamPipelinesScoped(ctx, scope, func(w *domain.Pipeline) error { seen = seen || w.ID == wf.ID; return nil })
				return seen, err
			},
		},
		where: `id = $1`, args: []any{wf.ID},
	}
}

func environmentPipelineRun(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	wf := environmentPipelineRow(t, ctx, q, projectID, environmentID)
	run := &domain.PipelineRun{
		ID: newID(), PipelineID: wf.ID, ProjectID: projectID, Status: domain.WfStatusRunning,
		TriggeredBy: domain.TriggerManual, Tags: map[string]string{"isolation": wf.ID},
	}
	require.NoError(t, q.CreatePipelineRun(ctx, run))
	is := func(r domain.PipelineRun) bool { return r.ID == run.ID }
	return environmentRow{
		lists: []func(context.Context, store.TenantScope) (bool, error){
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListPipelineRunsByProjectScoped(ctx, scope, nil, 100, nil)
				return slices.ContainsFunc(listed, is), err
			},
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListPipelineRunsByTagScoped(ctx, scope, "isolation", wf.ID, 100, nil)
				return slices.ContainsFunc(listed, is), err
			},
			func(ctx context.Context, scope store.TenantScope) (bool, error) {
				listed, err := q.ListPipelineRunsScoped(ctx, scope, wf.ID, 100, nil)
				return slices.ContainsFunc(listed, is), err
			},
		},
		where: `id = $1`, args: []any{run.ID},
	}
}

// A worker id keeps its environment while it holds an open task, so a stream of
// another environment cannot take over the task and report its result.
func TestWorkerIDWithOpenTasksStaysInItsEnvironment(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectID := newID()
	project := scopedProject(projectID)
	staging := mustEnvironmentScope(t, ctx, q, project, "staging")
	production := mustEnvironmentScope(t, ctx, q, project, "production")

	job := environmentJobRow(t, ctx, q, projectID, staging.EnvironmentID())
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))
	// The worker holds no stream lease, so only its open task keeps the id.
	worker := environmentWorkerRow(t, ctx, q, projectID, staging.EnvironmentID())
	task := &domain.WorkerTask{
		ID: newID(), WorkerID: worker.ID, RunID: run.ID, ProjectID: projectID, Attempt: 1, Status: domain.WorkerTaskStatusAccepted,
	}
	require.NoError(t, q.CreateWorkerTask(ctx, task))

	taken := *worker
	taken.EnvironmentID = production.EnvironmentID()

	t.Run("DB-050 another environment is refused while a task is open", func(t *testing.T) {
		require.ErrorIs(t, q.RegisterWorker(ctx, &taken), store.ErrWorkerIDInUse)
		_, err := q.GetWorkerScoped(ctx, staging, worker.ID)
		require.NoError(t, err)
	})
	t.Run("DB-050 its own environment reconnects", func(t *testing.T) {
		require.NoError(t, q.RegisterWorker(ctx, worker))
	})
	t.Run("DB-050 another environment takes the id once no task is open", func(t *testing.T) {
		require.NoError(t, q.UpdateWorkerTaskStatus(ctx, task.ID, domain.WorkerTaskStatusCompleted))
		require.NoError(t, q.RegisterWorker(ctx, &taken))

		_, err := q.GetWorkerScoped(ctx, production, worker.ID)
		require.NoError(t, err)
		tasks, err := q.ListWorkerTasksByWorkerScoped(ctx, production, worker.ID, "", 10, 0)
		require.NoError(t, err)
		assert.Empty(t, tasks, "the finished task stays with the environment it ran in")
	})
}

// Each environment holds its own promoted deployment of a label: an
// environment-bound promotion leaves the others alone, and a project-wide one
// replaces them all.
func TestDeploymentPromotionStaysInItsEnvironment(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectID := newID()
	project := scopedProject(projectID)
	staging := mustEnvironmentScope(t, ctx, q, project, "staging")
	production := mustEnvironmentScope(t, ctx, q, project, "production")

	finalized := func(environmentID string) string {
		deployment := &domain.DeploymentVersion{ProjectID: projectID, Environment: "live", Runtime: "node", ArtifactURI: "s3://a"}
		require.NoError(t, q.CreateDeploymentVersion(store.ContextWithCallerEnvironment(ctx, environmentID), deployment))
		_, err := q.FinalizeDeploymentVersionScoped(ctx, project, deployment.ID, "", "op")
		require.NoError(t, err)
		return deployment.ID
	}
	promoted := func() []string {
		listed, err := q.ListDeploymentVersionsScoped(ctx, project, "live", 100, nil)
		require.NoError(t, err)
		return lo.FilterMap(listed, func(v domain.DeploymentVersion, _ int) (string, bool) { return v.ID, v.PromotedAt != nil })
	}

	wide := finalized("")
	inStaging := finalized(staging.EnvironmentID())
	inProduction := finalized(production.EnvironmentID())
	_, err := q.PromoteDeploymentVersionScoped(ctx, project, wide, "live", "op")
	require.NoError(t, err)

	t.Run("DB-050 an environment promotes beside the project's deployment", func(t *testing.T) {
		_, err := q.PromoteDeploymentVersionScoped(ctx, staging, inStaging, "live", "op")
		require.NoError(t, err)
		_, err = q.PromoteDeploymentVersionScoped(ctx, production, inProduction, "live", "op")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{wide, inStaging, inProduction}, promoted())
	})
	t.Run("DB-050 an environment's next promotion replaces only its own", func(t *testing.T) {
		next := finalized(staging.EnvironmentID())
		got, err := q.RollbackDeploymentVersionScoped(ctx, staging, next, "live", "op")
		require.NoError(t, err)
		assert.Equal(t, inStaging, got.RollbackFromDeployment)
		assert.ElementsMatch(t, []string{wide, next, inProduction}, promoted())
	})
	t.Run("DB-050 a project-wide promotion replaces every one", func(t *testing.T) {
		_, err := q.PromoteDeploymentVersionScoped(ctx, project, inProduction, "live", "op")
		require.NoError(t, err)
		assert.Equal(t, []string{inProduction}, promoted())
	})
}
