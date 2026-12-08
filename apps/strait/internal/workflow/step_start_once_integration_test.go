//go:build integration

package workflow

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	_, err = db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_running BEFORE UPDATE ON workflow_step_runs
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

	queries := store.NewWithContextRouting(db.Pool)
	pgq := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{
		ConsumerName: "start-once-" + uuid.Must(uuid.NewV7()).String(),
	})
	project := testutil.ID("project-start-once")
	require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-start-once", Name: "start once"}))
	wf := testutil.MustCreateWorkflow(t, ctx, queries, &testutil.WorkflowOpts{ProjectID: new(project)})
	job := testutil.MustCreateJob(t, ctx, queries, &testutil.JobOpts{ProjectID: new(project)})
	testutil.MustCreateWorkflowStep(t, ctx, queries, wf.ID, &testutil.WorkflowStepOpts{JobID: new(job.ID), StepRef: new("only")})
	require.NoError(t, queries.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))

	t.Run("DUR-032 a step that lost its running write starts one job run", func(t *testing.T) {
		allow := refuseRunningWrite(t, db)
		_, err := NewWorkflowEngine(queries, pgq, slog.Default()).TriggerWorkflow(ctx, wf.ID, project, nil, "manual", nil, nil)
		require.Error(t, err, "the starter saw the lost write")

		var stepRunID, workflowRunID string
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT id, workflow_run_id FROM workflow_step_runs ORDER BY created_at DESC LIMIT 1`).Scan(&stepRunID, &workflowRunID))
		allow()
		// The lost write rolled the start back, so the step run is still unstarted for the next caller.
		var startedAt *time.Time
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT started_at FROM workflow_step_runs WHERE id = $1`, stepRunID).Scan(&startedAt))
		require.Nil(t, startedAt, "the failed start left the step run unstarted")

		stepRun := loadStepRun(t, ctx, queries, workflowRunID)
		wfRun, err := queries.GetWorkflowRun(ctx, workflowRunID)
		require.NoError(t, err)
		step, err := queries.GetWorkflowStep(ctx, stepRun.WorkflowStepID)
		require.NoError(t, err)
		require.NoError(t, NewWorkflowEngine(queries, pgq, slog.Default()).startStep(ctx, stepRun, step, wfRun, nil))

		var jobRuns int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE workflow_step_run_id = $1`, stepRunID).Scan(&jobRuns))
		// The enqueue and the running write are one transaction, so the lost write took the first
		// job run with it and the second caller's enqueue is the only one.
		assert.Equal(t, 1, jobRuns, "job runs started for one step run")
	})
}

func loadStepRun(t *testing.T, ctx context.Context, q *store.Queries, workflowRunID string) *domain.WorkflowStepRun {
	t.Helper()
	runs, err := q.ListStepRunsByWorkflowRun(ctx, workflowRunID, 10, nil)
	require.NoError(t, err)
	require.Len(t, runs, 1)
	return &runs[0]
}
