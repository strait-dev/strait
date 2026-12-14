//go:build integration

package pipelines_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

type canaryEnv struct {
	db      *testutil.TestDB
	queries *store.Queries
	engine  *pipelines.PipelineEngine
	project string
	scope   store.ProjectScope
}

// canaryPipeline is a pipeline at version 2 with a canary from version 1.
type canaryPipeline struct {
	id       string
	canaryID string
}

func newCanaryEnv(t *testing.T) canaryEnv {
	t.Helper()
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "pipelinecanary")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(ctx) })
	require.NoError(t, db.CleanTables(ctx))

	queries := store.NewWithContextRouting(db.Pool)
	pgq := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{
		ConsumerName: "canary-" + uuid.Must(uuid.NewV7()).String(),
	})
	project := testutil.ID("project-canary")
	require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-canary", Name: "canary"}))
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	return canaryEnv{
		db:      db,
		queries: queries,
		engine:  pipelines.NewPipelineEngine(queries, pgq, slog.Default()),
		project: project,
		scope:   scope,
	}
}

func (e canaryEnv) start(t *testing.T, config *pipelines.AutoPromoteConfig) canaryPipeline {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(t, ctx, e.queries, &testutil.PipelineOpts{ProjectID: new(e.project)})
	job := testutil.MustCreateJob(t, ctx, e.queries, &testutil.JobOpts{ProjectID: new(e.project)})
	testutil.MustCreatePipelineStep(t, ctx, e.queries, wf.ID, &testutil.PipelineStepOpts{JobID: new(job.ID), StepRef: new("only")})
	require.NoError(t, e.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	require.NoError(t, e.queries.UpdatePipeline(ctx, wf))
	require.NoError(t, e.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	require.Equal(t, 2, wf.Version)

	canary := &domain.CanaryDeployment{
		PipelineID: wf.ID, ProjectID: e.project, SourceVersion: 1, TargetVersion: 2,
		TrafficPct: 10, Status: "active", AutoPromote: pipelines.MarshalAutoPromoteConfig(config),
	}
	require.NoError(t, e.queries.CreateCanaryDeployment(ctx, canary))
	return canaryPipeline{id: wf.ID, canaryID: canary.ID}
}

// finish records n runs of one version that ended in status after took.
func (e canaryEnv) finish(t *testing.T, w canaryPipeline, version, n int, status domain.PipelineRunStatus, took time.Duration) {
	t.Helper()
	ctx := context.Background()
	for range n {
		run := testutil.MustCreatePipelineRun(t, ctx, e.queries, w.id, &testutil.PipelineRunOpts{ProjectID: new(e.project)})
		_, err := e.db.Pool.Exec(ctx, `UPDATE pipeline_runs
			SET pipeline_version = $2, status = $3, failure_reason = CASE $3 WHEN 'failed' THEN 'job_error' END, started_at = NOW() - make_interval(secs => $4), finished_at = NOW()
			WHERE id = $1`, run.ID, version, string(status), took.Seconds())
		require.NoError(t, err)
	}
}

// age moves the canary and the runs so far one hour into the past.
func (e canaryEnv) age(t *testing.T, w canaryPipeline) {
	t.Helper()
	ctx := context.Background()
	_, err := e.db.Pool.Exec(ctx, `UPDATE canary_deployments
		SET created_at = created_at - interval '1 hour', updated_at = updated_at - interval '1 hour'
		WHERE pipeline_id = $1`, w.id)
	require.NoError(t, err)
	_, err = e.db.Pool.Exec(ctx, `UPDATE pipeline_runs
		SET created_at = created_at - interval '1 hour', started_at = started_at - interval '1 hour',
		    finished_at = finished_at - interval '1 hour'
		WHERE pipeline_id = $1`, w.id)
	require.NoError(t, err)
}

func (e canaryEnv) evaluate(t *testing.T) {
	t.Helper()
	require.NoError(t, pipelines.NewCanaryEvaluator(e.queries, slog.Default()).Evaluate(context.Background()))
}

func (e canaryEnv) state(t *testing.T, w canaryPipeline) (status string, trafficPct int) {
	t.Helper()
	require.NoError(t, e.db.Pool.QueryRow(context.Background(),
		`SELECT status, traffic_pct FROM canary_deployments WHERE id = $1`, w.canaryID).Scan(&status, &trafficPct))
	return status, trafficPct
}

func (e canaryEnv) assertState(t *testing.T, w canaryPipeline, wantStatus string, wantPct int) {
	t.Helper()
	status, pct := e.state(t, w)
	assert.Equal(t, wantStatus, status)
	assert.Equal(t, wantPct, pct)
}

func (e canaryEnv) triggeredVersion(t *testing.T, w canaryPipeline) int {
	t.Helper()
	run, err := e.engine.TriggerPipeline(context.Background(), w.id, e.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	return run.PipelineVersion
}

func (e canaryEnv) auditActions(t *testing.T, w canaryPipeline) []string {
	t.Helper()
	rows, err := e.db.Pool.Query(context.Background(),
		`SELECT actor_type || ' ' || action FROM record_entries WHERE project_id = $1 AND subject_id = $2 ORDER BY seq`,
		e.project, w.canaryID)
	require.NoError(t, err)
	defer rows.Close()
	var actions []string
	for rows.Next() {
		var action string
		require.NoError(t, rows.Scan(&action))
		actions = append(actions, action)
	}
	require.NoError(t, rows.Err())
	return actions
}

func TestCanaryEvaluation(t *testing.T) {
	env := newCanaryEnv(t)
	ctx := context.Background()
	config := &pipelines.AutoPromoteConfig{
		Enabled:              true,
		Steps:                []int{10, 50, 100},
		Interval:             15 * time.Minute,
		FailureRateThreshold: 5,
		LatencyP99Threshold:  10 * time.Second,
	}

	t.Run("RUNS-223 under five target runs the canary holds", func(t *testing.T) {
		w := env.start(t, config)
		env.age(t, w)
		env.finish(t, w, 2, 4, domain.WfStatusFailed, time.Second)

		env.evaluate(t)

		env.assertState(t, w, "active", 10)
	})

	t.Run("RUNS-224 nothing moves before the interval has passed", func(t *testing.T) {
		w := env.start(t, config)
		env.finish(t, w, 2, 5, domain.WfStatusFailed, time.Second)

		env.evaluate(t)

		env.assertState(t, w, "active", 10)
	})

	t.Run("RUNS-224 healthy windows walk the steps and complete at 100", func(t *testing.T) {
		w := env.start(t, config)
		env.age(t, w)
		env.finish(t, w, 2, 5, domain.WfStatusCompleted, time.Second)
		env.finish(t, w, 1, 5, domain.WfStatusFailed, time.Second)

		env.evaluate(t)
		env.assertState(t, w, "active", 50)

		env.age(t, w)
		env.evaluate(t)
		env.assertState(t, w, "active", 50) // runs from before the move are not new evidence

		env.finish(t, w, 2, 5, domain.WfStatusCompleted, time.Second)
		env.evaluate(t)
		env.assertState(t, w, "completed", 100)
		assert.Equal(t, []string{"system canary_deployment.updated", "system canary_deployment.updated"}, env.auditActions(t, w))
	})

	t.Run("RUNS-223 a failure rate over the threshold rolls back to the source version", func(t *testing.T) {
		w := env.start(t, config)
		env.age(t, w)
		env.finish(t, w, 2, 4, domain.WfStatusCompleted, time.Second)
		env.finish(t, w, 2, 1, domain.WfStatusFailed, time.Second)

		env.evaluate(t)

		env.assertState(t, w, "rolled_back", 0)
		assert.Equal(t, []string{"system canary_deployment.rolled_back"}, env.auditActions(t, w))
		assert.Equal(t, 1, env.triggeredVersion(t, w), "new runs stay off the rejected version")

		wf, err := env.queries.GetPipeline(ctx, w.id)
		require.NoError(t, err)
		require.NoError(t, env.queries.UpdatePipeline(ctx, wf))
		require.NoError(t, env.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
		assert.Equal(t, wf.Version, env.triggeredVersion(t, w), "an edit ends the rollback")
	})

	t.Run("RUNS-223 a p99 latency over the threshold rolls back", func(t *testing.T) {
		w := env.start(t, config)
		env.age(t, w)
		env.finish(t, w, 2, 5, domain.WfStatusCompleted, 30*time.Second)

		env.evaluate(t)

		env.assertState(t, w, "rolled_back", 0)
	})

	t.Run("RUNS-224 a canary without auto promote is left to its operator", func(t *testing.T) {
		w := env.start(t, nil)
		env.age(t, w)
		env.finish(t, w, 2, 5, domain.WfStatusFailed, time.Second)

		env.evaluate(t)

		env.assertState(t, w, "active", 10)
	})

	t.Run("RUNS-224 a step computed before an operator's change is dropped", func(t *testing.T) {
		w := env.start(t, config)
		env.age(t, w)
		seen, err := env.queries.GetActiveCanaryDeployment(ctx, env.scope, w.id)
		require.NoError(t, err)
		require.NoError(t, env.queries.UpdateCanaryDeploymentTraffic(ctx, env.scope, w.id, 0))

		moved, err := env.queries.MoveCanaryDeployment(ctx, env.scope, *seen, 50, "active", domain.AuditEvent{
			ActorID: "system", ActorType: "system", Action: domain.AuditActionCanaryDeploymentUpdated,
			ResourceType: "canary_deployment", ResourceID: w.canaryID,
		})

		require.NoError(t, err)
		assert.False(t, moved)
		env.assertState(t, w, "active", 0)
		assert.Empty(t, env.auditActions(t, w), "a move that is not made is not recorded")
	})

	t.Run("RUNS-224 a move whose record entry cannot be written is not made", func(t *testing.T) {
		w := env.start(t, config)
		env.age(t, w)
		env.finish(t, w, 2, 5, domain.WfStatusFailed, time.Second)
		refuse := func(statement string) {
			_, err := env.db.Pool.Exec(ctx, statement)
			require.NoError(t, err)
		}
		refuse(`CREATE FUNCTION canary_test_refuse() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'record is away'; END $$`)
		refuse(`CREATE TRIGGER canary_test_refuse BEFORE INSERT ON record_entries
			FOR EACH ROW EXECUTE FUNCTION canary_test_refuse()`)
		t.Cleanup(func() { refuse(`DROP FUNCTION IF EXISTS canary_test_refuse() CASCADE`) })

		err := pipelines.NewCanaryEvaluator(env.queries, slog.Default()).Evaluate(ctx)

		require.ErrorContains(t, err, "record is away")
		env.assertState(t, w, "active", 10)

		refuse(`DROP FUNCTION canary_test_refuse() CASCADE`)
		env.evaluate(t)
		env.assertState(t, w, "rolled_back", 0)
		assert.Equal(t, []string{"system canary_deployment.rolled_back"}, env.auditActions(t, w))
	})

	t.Run("RUNS-224 an operator's rollback also keeps new runs on the source version", func(t *testing.T) {
		w := env.start(t, config)
		require.NoError(t, env.queries.CompleteCanaryDeployment(ctx, env.scope, w.id, "rolled_back"))

		env.assertState(t, w, "rolled_back", 0)
		assert.Equal(t, 1, env.triggeredVersion(t, w))
	})
}
