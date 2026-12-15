//go:build integration

package pipelines

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog/pipetrace"
)

// refuseRunningWrite makes the write that marks a step run running fail until the returned
// function is called, as a database that fails over right after the job run was enqueued does.
func refuseRunningWrite(t *testing.T, db *testutil.TestDB) func() {
	t.Helper()
	ctx := context.Background()
	_, err := db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_running() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'running write lost'; END $$`)
	require.NoError(t, err)
	_, err = db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_running BEFORE UPDATE ON pipeline_step_runs
		FOR EACH ROW WHEN (NEW.status = 'running') EXECUTE FUNCTION test_refuse_running()`)
	require.NoError(t, err)
	allow := func() {
		_, err := db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_running() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	return allow
}

// TestIntegration_StepStartAfterLostRunningWrite pins that a step whose start lost the write that
// marks it running does not get a second job run when another caller takes the step up.
func TestIntegration_StepStartAfterLostRunningWrite(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "stepstartonce")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(ctx) })
	require.NoError(t, db.CleanTables(ctx))
	pipetrace.Watch(t, db.Pool)

	queries := store.NewWithContextRouting(db.Pool)
	pgq := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{
		ConsumerName: "start-once-" + uuid.Must(uuid.NewV7()).String(),
	})
	project := testutil.ID("project-start-once")
	require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-start-once", Name: "start once"}))
	wf := testutil.MustCreatePipeline(t, ctx, queries, &testutil.PipelineOpts{ProjectID: new(project)})
	job := testutil.MustCreateJob(t, ctx, queries, &testutil.JobOpts{ProjectID: new(project)})
	step := testutil.MustCreatePipelineStep(t, ctx, queries, wf.ID, &testutil.PipelineStepOpts{JobID: new(job.ID), StepRef: new("only")})
	engine := NewPipelineEngine(queries, pgq, slog.Default())

	t.Run("DUR-032 a trigger that lost the running write of its first step leaves no run", func(t *testing.T) {
		allow := refuseRunningWrite(t, db)
		_, err := engine.TriggerPipeline(ctx, wf.ID, project, nil, "manual", nil, nil)
		require.Error(t, err, "the caller sees the lost write")
		allow()

		var runs int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, project).Scan(&runs))
		assert.Zero(t, runs, "the caller was told that nothing started")
	})

	t.Run("DUR-032 a step that lost its running write starts one job run", func(t *testing.T) {
		wfRun := testutil.MustCreatePipelineRun(t, ctx, queries, wf.ID, &testutil.PipelineRunOpts{ProjectID: new(project)})
		stepRunID := testutil.MustCreatePipelineStepRun(t, ctx, queries, wfRun.ID, step.ID, &testutil.PipelineStepRunOpts{StepRef: &step.StepRef}).ID
		start := func(stepRun *domain.PipelineStepRun) error {
			return engine.inTransition(ctx, func(ctx context.Context, e *PipelineEngine) error {
				return e.startStep(ctx, stepRun, step, wfRun, nil)
			})
		}
		allow := refuseRunningWrite(t, db)
		require.Error(t, start(loadStepRun(t, ctx, queries, wfRun.ID)), "the starter saw the lost write")
		allow()
		// The lost write rolled the start back, so the step run is still unstarted for the next caller.
		stepRun := loadStepRun(t, ctx, queries, wfRun.ID)
		require.Nil(t, stepRun.StartedAt, "the failed start left the step run unstarted")
		require.NoError(t, start(stepRun))

		var jobRuns int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE pipeline_step_run_id = $1`, stepRunID).Scan(&jobRuns))
		// The enqueue and the running write are one transaction, so the lost write took the first
		// job run with it and the second caller's enqueue is the only one.
		assert.Equal(t, 1, jobRuns, "job runs started for one step run")
	})
}

func loadStepRun(t *testing.T, ctx context.Context, q *store.Queries, pipelineRunID string) *domain.PipelineStepRun {
	t.Helper()
	runs, err := q.ListStepRunsByPipelineRun(ctx, pipelineRunID, 10, nil)
	require.NoError(t, err)
	require.Len(t, runs, 1)
	return &runs[0]
}
