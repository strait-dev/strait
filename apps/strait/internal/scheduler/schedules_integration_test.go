//go:build integration

package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// serviceWorkflowTrigger is the adapter cmd/strait gives the scheduler.
type serviceWorkflowTrigger struct {
	service *workflows.Service
	before  func()
}

func (w serviceWorkflowTrigger) TriggerScheduledWorkflow(ctx context.Context, fire WorkflowFire) (*domain.WorkflowRun, error) {
	if w.before != nil {
		w.before()
	}
	scope, err := store.NewProjectScope(fire.ProjectID)
	if err != nil {
		return nil, err
	}
	run, _, err := w.service.Trigger(ctx, scope, &workflows.TriggerRequest{
		WorkflowID: fire.WorkflowID, Payload: fire.Payload, IdempotencyKey: fire.Key,
		TriggeredBy: domain.TriggerCron, CreatedBy: fire.CreatedBy, Admit: fire.Admit,
	})
	return run, err
}

// hookedPipelineTrigger runs before ahead of every start.
type hookedPipelineTrigger struct {
	PipelineTrigger

	before func()
}

func (h hookedPipelineTrigger) TriggerLoadedPipeline(ctx context.Context, wf *domain.Pipeline, projectID string, payload json.RawMessage,
	triggeredBy string, overrides []domain.StepOverride, tags map[string]string,
) (*domain.PipelineRun, error) {
	if h.before != nil {
		h.before()
	}
	return h.PipelineTrigger.TriggerLoadedPipeline(ctx, wf, projectID, payload, triggeredBy, overrides, tags)
}

// scheduleFixture is a project with a job, a pipeline and a workflow, none with a schedule.
type scheduleFixture struct {
	trigCronFixture
	scope    store.ProjectScope
	targets  map[domain.ScheduleTargetKind]string
	engine   *pipelines.PipelineEngine
	callback *pipelines.StepCallback
	service  *workflows.Service
}

var scheduleKinds = []domain.ScheduleTargetKind{domain.ScheduleTargetJob, domain.ScheduleTargetPipeline, domain.ScheduleTargetWorkflow}

func newScheduleFixture(t *testing.T, ctx context.Context) scheduleFixture {
	t.Helper()
	f := scheduleFixture{trigCronFixture: newTrigCronFixture(t, ctx)}
	f.st.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	f.scope = testutil.AccessProjectScope(f.job.ProjectID)
	job := f.addJob(t, ctx, func(j *domain.Job) { j.Cron = "" })
	require.NoError(t, f.st.DeleteSchedule(ctx, f.scope, f.job.ID))
	pipeline := f.cronPipeline(t, ctx)
	require.NoError(t, testutil.AddPipelineStep(ctx, f.st, &domain.PipelineStep{PipelineID: pipeline.ID, StepRef: "a", JobID: f.job.ID}))
	require.NoError(t, f.st.DeleteSchedule(ctx, f.scope, pipeline.ID))

	routed := store.NewWithContextRouting(f.pool)
	var err error
	f.service, err = workflows.New(workflows.Config{
		Store: routed, CheckURL: func(context.Context, string) error { return nil },
		RunCreated: func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
			return f.pq.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
				RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
			})
		},
	})
	require.NoError(t, err)
	quiet := slog.New(slog.DiscardHandler)
	f.engine = pipelines.NewPipelineEngine(routed, f.pq, quiet)
	f.callback = pipelines.NewStepCallback(routed, f.engine, quiet)
	f.targets = map[domain.ScheduleTargetKind]string{
		domain.ScheduleTargetJob: job.ID, domain.ScheduleTargetPipeline: pipeline.ID,
		domain.ScheduleTargetWorkflow: f.register(t, ctx, "v1", nil),
	}
	return f
}

func (f scheduleFixture) register(t *testing.T, ctx context.Context, version string, schema json.RawMessage) string {
	t.Helper()
	reg, err := f.st.RegisterWorkflows(ctx, f.scope, &store.WorkflowRegistration{
		CodeVersion: version, Protocol: domain.WorkflowProtocolVersion, URL: "https://example.com/workflows",
		SigningSecret: crypto.NewSecretString("a-signing-secret-of-at-least-32-bytes"),
		Workflows: []store.RegisteredDefinition{{
			Slug: "orders", Hash: sha256.Sum256([]byte(version)),
			Definition: domain.WorkflowDefinition{Name: "orders", MaxAttempts: 3, InputSchema: schema},
		}},
	})
	require.NoError(t, err)
	return reg.Workflows[0].WorkflowID
}

func (f scheduleFixture) create(t *testing.T, ctx context.Context, kind domain.ScheduleTargetKind, name string, change func(*domain.Schedule)) *domain.Schedule {
	t.Helper()
	schedule := &domain.Schedule{TargetKind: kind, TargetID: f.targets[kind], Name: name, Cron: "* * * * *"}
	if change != nil {
		change(schedule)
	}
	require.NoError(t, f.st.CreateSchedule(ctx, f.scope, schedule))
	return schedule
}

// leader is a schedule leader wired as cmd/strait wires it. before runs between the read of a pipeline or workflow
// schedule and the start of its run.
func (f scheduleFixture) leader(before func()) *CronScheduler {
	return NewCronScheduler(store.NewWithContextRouting(f.pool), f.pq, hookedPipelineTrigger{PipelineTrigger: f.engine, before: before}).
		WithPipelineCallback(f.callback).
		WithWorkflowTrigger(serviceWorkflowTrigger{service: f.service, before: before})
}

// fireAt puts every schedule that is not paused at the minute and runs one pass.
func (f scheduleFixture) fireAt(t *testing.T, ctx context.Context, at time.Time, before func()) {
	t.Helper()
	_, err := f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1, pending_since = NULL, attempts = 0 WHERE paused_at IS NULL`, at)
	require.NoError(t, err)
	fireDue(t, f.leader(before))
}

type scheduledRun struct {
	ID, ScheduleID, ScheduleName, TriggeredBy, State string
	Payload                                          string
}

func (f scheduleFixture) runsOfTarget(t *testing.T, ctx context.Context, kind domain.ScheduleTargetKind) []scheduledRun {
	t.Helper()
	rows, err := f.pool.Query(ctx, `
		SELECT id::text, COALESCE(schedule_id::text, ''), COALESCE(schedule_name, ''), triggered_by, state, COALESCE(payload::text, '')
		FROM runs WHERE definition_id = $1 ORDER BY schedule_name, created_at, id`, f.targets[kind])
	require.NoError(t, err)
	defer rows.Close()
	var runs []scheduledRun
	for rows.Next() {
		var r scheduledRun
		require.NoError(t, rows.Scan(&r.ID, &r.ScheduleID, &r.ScheduleName, &r.TriggeredBy, &r.State, &r.Payload))
		runs = append(runs, r)
	}
	require.NoError(t, rows.Err())
	return runs
}

func (f scheduleFixture) get(t *testing.T, ctx context.Context, id string) *domain.Schedule {
	t.Helper()
	schedule, err := f.st.GetSchedule(ctx, f.scope, id)
	require.NoError(t, err)
	return schedule
}

func TestTRIG012_DeletedScheduleFiresNoMoreAndItsRunsKeepNamingIt(t *testing.T) {
	ctx := context.Background()
	f := newScheduleFixture(t, ctx)
	for _, kind := range scheduleKinds {
		t.Run("TRIG-012 "+string(kind), func(t *testing.T) {
			deleted, stays := f.create(t, ctx, kind, "deleted", nil), f.create(t, ctx, kind, "stays", nil)
			at := f.currentMinute(t)
			f.fireAt(t, ctx, at, nil)
			before := f.runsOfTarget(t, ctx, kind)
			require.Len(t, before, 2)
			assert.Equal(t, []string{deleted.ID, "deleted", domain.TriggerCron}, []string{before[0].ScheduleID, before[0].ScheduleName, before[0].TriggeredBy})
			assert.Equal(t, stays.ID, before[1].ScheduleID)
			shown := f.get(t, ctx, deleted.ID)
			assert.Equal(t, before[0].ID, shown.LastRunID)
			require.NotNil(t, shown.LastFiredAt)
			assert.True(t, shown.LastFiredAt.Equal(at))

			require.NoError(t, f.st.DeleteSchedule(ctx, f.scope, deleted.ID))
			assert.Equal(t, before, f.runsOfTarget(t, ctx, kind), "the runs go on and name the schedule")
			f.fireAt(t, ctx, at.Add(-time.Minute), nil)
			f.fireAt(t, ctx, at, nil)
			after := f.runsOfTarget(t, ctx, kind)
			assert.Equal(t, before, after, "the deleted schedule does not fire, and the other repeats no time")
			require.NoError(t, f.st.DeleteSchedule(ctx, f.scope, stays.ID))
		})
	}
}

// A change that is answered between the read of a schedule and the start of its run wins.
func TestTRIG012_NoFireAfterAnAnsweredChange(t *testing.T) {
	ctx := context.Background()
	f := newScheduleFixture(t, ctx)
	for name, change := range map[string]func(id string) error{
		"delete": func(id string) error { return f.st.DeleteSchedule(ctx, f.scope, id) },
		"pause":  func(id string) error { _, err := f.st.PauseSchedule(ctx, f.scope, id, "now"); return err },
		"change": func(id string) error {
			_, err := f.st.UpdateSchedule(ctx, f.scope, id, domain.ScheduleChange{Cron: new("0 0 1 1 *")})
			return err
		},
	} {
		for _, kind := range []domain.ScheduleTargetKind{domain.ScheduleTargetPipeline, domain.ScheduleTargetWorkflow} {
			t.Run("TRIG-012 "+name+" "+string(kind), func(t *testing.T) {
				schedule := f.create(t, ctx, kind, name, nil)
				calls := 0
				f.fireAt(t, ctx, f.currentMinute(t), func() {
					calls++
					assert.NoError(t, change(schedule.ID))
				})
				require.Equal(t, 1, calls, "the change came between the read and the start")
				assert.Empty(t, f.runsOfTarget(t, ctx, kind))
				fireDue(t, f.leader(nil))
				assert.Empty(t, f.runsOfTarget(t, ctx, kind))
				if name != "delete" {
					require.NoError(t, f.st.DeleteSchedule(ctx, f.scope, schedule.ID))
				}
			})
		}
	}
}

func TestSchedulesOfOneTargetFireWithTheirOwnPayload_TRIG010(t *testing.T) {
	ctx := context.Background()
	f := newScheduleFixture(t, ctx)
	for _, kind := range scheduleKinds {
		f.create(t, ctx, kind, "a", func(s *domain.Schedule) { s.Payload = json.RawMessage(`{"shop": 1}`) })
		f.create(t, ctx, kind, "b", func(s *domain.Schedule) { s.Payload = json.RawMessage(`{"shop": 2}`) })
	}
	at := f.currentMinute(t)
	f.fireAt(t, ctx, at, nil)
	f.fireAt(t, ctx, at, nil)
	for _, kind := range scheduleKinds {
		t.Run(string(kind), func(t *testing.T) {
			runs := f.runsOfTarget(t, ctx, kind)
			require.Len(t, runs, 2, "one run for each schedule, and none again for the same time")
			assert.JSONEq(t, `{"shop": 1}`, runs[0].Payload)
			assert.JSONEq(t, `{"shop": 2}`, runs[1].Payload)
		})
	}
}

func TestTargetThatIsOffRefusesTheFire_TRIG011(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		kind       domain.ScheduleTargetKind
		off, on    string
		wantReason string
	}{
		{domain.ScheduleTargetJob, `UPDATE jobs SET enabled = false WHERE id = $1`, `UPDATE jobs SET enabled = true WHERE id = $1`, domain.ScheduleRefusedJobDisabled},
		{domain.ScheduleTargetJob, `UPDATE jobs SET paused = true WHERE id = $1`, `UPDATE jobs SET paused = false WHERE id = $1`, domain.ScheduleRefusedJobPaused},
		{domain.ScheduleTargetPipeline, `UPDATE pipelines SET enabled = false WHERE id = $1`, `UPDATE pipelines SET enabled = true WHERE id = $1`, domain.ScheduleRefusedPipelineDisabled},
		{domain.ScheduleTargetWorkflow, `UPDATE workflows SET enabled = false WHERE id = $1`, `UPDATE workflows SET enabled = true WHERE id = $1`, domain.ScheduleRefusedWorkflowDisabled},
		{domain.ScheduleTargetWorkflow, `UPDATE workflows SET archived_at = now() WHERE id = $1`, `UPDATE workflows SET archived_at = NULL WHERE id = $1`, domain.ScheduleRefusedWorkflowArchived},
	} {
		t.Run("TRIG-011 "+tc.wantReason, func(t *testing.T) {
			f := newScheduleFixture(t, ctx)
			schedule := f.create(t, ctx, tc.kind, "s", nil)
			_, err := f.pool.Exec(ctx, tc.off, f.targets[tc.kind])
			require.NoError(t, err)
			at := f.currentMinute(t)
			f.fireAt(t, ctx, at, nil)
			shown := f.get(t, ctx, schedule.ID)
			assert.Equal(t, tc.wantReason, shown.LastRefusedReason)
			require.NotNil(t, shown.LastRefusedAt)
			assert.True(t, shown.LastRefusedAt.Equal(at))
			assert.Nil(t, shown.LastFiredAt)

			_, err = f.pool.Exec(ctx, tc.on, f.targets[tc.kind])
			require.NoError(t, err)
			fireDue(t, f.leader(nil))
			assert.Empty(t, f.runsOfTarget(t, ctx, tc.kind), "a time that was refused is not made up for")
			f.fireAt(t, ctx, at, nil)
			assert.Len(t, f.runsOfTarget(t, ctx, tc.kind), 1, "the schedule fires once the target is on")
		})
	}
}

func TestScheduleFireIsHeldToTheSchemaAndTheLimits_TRIG043(t *testing.T) {
	ctx := context.Background()
	schema := json.RawMessage(`{"type":"object","required":["day"]}`)

	for _, kind := range []domain.ScheduleTargetKind{domain.ScheduleTargetJob, domain.ScheduleTargetWorkflow} {
		t.Run("the schema of the "+string(kind)+" changed since", func(t *testing.T) {
			f := newScheduleFixture(t, ctx)
			schedule := f.create(t, ctx, kind, "s", func(s *domain.Schedule) { s.Payload = json.RawMessage(`{"week": 1}`) })
			if kind == domain.ScheduleTargetJob {
				_, err := f.pool.Exec(ctx, `UPDATE jobs SET payload_schema = $2 WHERE id = $1`, f.targets[kind], schema)
				require.NoError(t, err)
			} else {
				require.Equal(t, f.targets[kind], f.register(t, ctx, "v2", schema))
			}
			at := f.currentMinute(t)
			f.fireAt(t, ctx, at, nil)
			assert.Empty(t, f.runsOfTarget(t, ctx, kind))
			assert.Equal(t, domain.ScheduleRefusedPayload, f.get(t, ctx, schedule.ID).LastRefusedReason)
			require.Len(t, f.rejections(t, ctx), 1)
			assert.Equal(t, string(kind), f.rejections(t, ctx)[0].Payload["target_type"])
		})
	}

	t.Run("a workflow schedule is held to the run quota of the project", func(t *testing.T) {
		f := newScheduleFixture(t, ctx)
		f.setSettings(t, ctx, 1)
		schedule := f.create(t, ctx, domain.ScheduleTargetWorkflow, "s", nil)
		f.enqueue(t, ctx, f.job)
		f.fireAt(t, ctx, f.currentMinute(t), nil)
		assert.Empty(t, f.runsOfTarget(t, ctx, domain.ScheduleTargetWorkflow))
		assert.NotEmpty(t, f.get(t, ctx, schedule.ID).LastRefusedReason)
		assert.Len(t, f.rejections(t, ctx), 1)
	})
}

func TestWorkflowScheduleOverlap_TRIG032(t *testing.T) {
	ctx := context.Background()
	policy := func(p domain.CronOverlapPolicy) func(*domain.Schedule) {
		return func(s *domain.Schedule) { s.OverlapPolicy = p }
	}

	t.Run("TRIG-038 two schedules of a target that skip start one run", func(t *testing.T) {
		for _, kind := range []domain.ScheduleTargetKind{domain.ScheduleTargetJob, domain.ScheduleTargetWorkflow} {
			f := newScheduleFixture(t, ctx)
			f.create(t, ctx, kind, "a", policy(domain.OverlapPolicySkip))
			f.create(t, ctx, kind, "b", policy(domain.OverlapPolicySkip))
			at := f.currentMinute(t)
			_, err := f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1`, at)
			require.NoError(t, err)
			fireDue(t, f.leader(nil).WithFireWorkers(4))
			assert.Len(t, f.runsOfTarget(t, ctx, kind), 1, kind)
		}
	})

	t.Run("TRIG-032 cancel_running replaces the older runs of the workflow", func(t *testing.T) {
		f := newScheduleFixture(t, ctx)
		kind := domain.ScheduleTargetWorkflow
		old := f.create(t, ctx, kind, "a-old", nil)
		at := f.currentMinute(t)
		f.fireAt(t, ctx, at, nil)
		require.NoError(t, f.st.DeleteSchedule(ctx, f.scope, old.ID))
		f.create(t, ctx, kind, "b-new", policy(domain.OverlapPolicyCancelRunning))
		f.fireAt(t, ctx, at, nil)
		runs := f.runsOfTarget(t, ctx, kind)
		require.Len(t, runs, 2)
		assert.Equal(t, []string{"canceled", "queued"}, []string{runs[0].State, runs[1].State})
	})
}

// A process that stopped after it made the run of a workflow and before it moved the schedule leaves the time due.
func TestWorkflowFireIsFinishedAfterACrash_TRIG048(t *testing.T) {
	ctx := context.Background()
	f := newScheduleFixture(t, ctx)
	schedule := f.create(t, ctx, domain.ScheduleTargetWorkflow, "s", nil)
	at := f.currentMinute(t)
	f.fireAt(t, ctx, at, nil)
	first := f.runsOfTarget(t, ctx, domain.ScheduleTargetWorkflow)
	require.Len(t, first, 1)
	// The claim and the trigger key are gone too, as they are long after.
	for _, query := range []string{`DELETE FROM idempotency_keys`, `DELETE FROM trigger_keys`} {
		_, err := f.pool.Exec(ctx, query)
		require.NoError(t, err)
	}
	f.fireAt(t, ctx, at, nil)
	assert.Equal(t, first, f.runsOfTarget(t, ctx, domain.ScheduleTargetWorkflow))
	assert.Equal(t, first[0].ID, f.get(t, ctx, schedule.ID).LastRunID)
}

// A scheduler without a workflow trigger loses no time of a workflow schedule.
func TestWorkflowScheduleWaitsForItsTrigger_TRIG045(t *testing.T) {
	ctx := context.Background()
	f := newScheduleFixture(t, ctx)
	schedule := f.create(t, ctx, domain.ScheduleTargetWorkflow, "s", nil)
	at := f.currentMinute(t)
	_, err := f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1`, at)
	require.NoError(t, err)
	cs := f.leader(nil)
	cs.workflowTrigger = nil
	fireDue(t, cs)
	assert.Empty(t, f.runsOfTarget(t, ctx, domain.ScheduleTargetWorkflow))
	assert.Equal(t, 1, f.count(t, ctx, `SELECT count(*) FROM schedules WHERE id = $1 AND pending_since = $2`, schedule.ID, at))
}

// The schedule of a job or pipeline keeps its fire keys when the table changes under it: a time that fired before does
// not fire again, and one that was due still fires.
func TestFiringAcrossTheSchedulesMigration_TRIG048(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	st := store.NewWithContextRouting(db.Pool)
	f := trigCronFixture{pool: db.Pool, st: st, pq: queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{})}
	project := uuid.Must(uuid.NewV7()).String()
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-" + project, Name: "p"}))
	newJob := func(name string) *domain.Job {
		job := &domain.Job{
			ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project, Name: name, Slug: name, Cron: "* * * * *", Timezone: "Europe/Lisbon",
			EndpointURL: "https://example.com/cron", MaxAttempts: 1, TimeoutSecs: 60, Enabled: true, CronOverlapPolicy: domain.OverlapPolicySkip,
		}
		require.NoError(t, st.CreateJob(ctx, job))
		return job
	}
	migrate := func(direction string, names ...string) {
		for _, name := range names {
			_, err := db.Pool.Exec(ctx, testutil.MigrationSQL(t, name, direction))
			require.NoError(t, err, name)
		}
	}
	fired, due, off := newJob("fired"), newJob("due"), newJob("off")
	f.job = fired
	_, err = db.Pool.Exec(ctx, `UPDATE jobs SET enabled = false WHERE id = $1`, off.ID)
	require.NoError(t, err)
	_, err = db.Pool.Exec(ctx, `UPDATE schedules SET next_fire_at = 'infinity' WHERE target_id <> $1`, fired.ID)
	require.NoError(t, err)
	at := f.currentMinute(t)
	f.makeDue(t, ctx, fired.ID, at)
	fireDue(t, f.scheduler(ctx, f.pq, time.Now()))
	require.Equal(t, 1, f.runsFor(t, ctx, at))

	migrate("down", "run_schedule", "schedules_identity")
	require.Equal(t, 2, f.count(t, ctx, `SELECT count(*) FROM schedules`), "a job that is off had no row")
	_, err = db.Pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1`, at)
	require.NoError(t, err)
	migrate("up", "schedules_identity", "run_schedule")

	// The schema changed under the prepared statements of the pool.
	db.Pool.Reset()
	fireDue(t, f.scheduler(ctx, f.pq, time.Now()))
	assert.Equal(t, 1, f.runsFor(t, ctx, at), "the time that fired before the migration does not fire again")
	assert.Equal(t, 1, f.count(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1 AND idempotency_key = $2`, due.ID, cronFireKey(due.ID, at)),
		"the time that was due fires")
	assert.Zero(t, f.count(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1`, off.ID))
	for _, job := range []*domain.Job{fired, due, off} {
		schedule, err := st.GetSchedule(ctx, testutil.AccessProjectScope(project), job.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{job.ID, "default", "* * * * *", "Europe/Lisbon", "skip"},
			[]string{schedule.TargetID, schedule.Name, schedule.Cron, schedule.Timezone, string(schedule.OverlapPolicy)})
	}
}
