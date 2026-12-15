//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/testutil"
)

func TestConform_PIPE054_EditedPipelineLeavesItsRunsAlone(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	run := s.run(t, jobStep("a"), jobStep("b", "a"))

	t.Run("PIPE-054 a run goes on with the steps of its version after the pipeline was edited", func(t *testing.T) {
		wf, err := s.queries.GetPipeline(ctx, run.PipelineID)
		require.NoError(t, err)
		require.NoError(t, s.queries.PublishPipeline(ctx, wf, []domain.PipelineStep{{StepRef: "other", JobID: s.jobID}}))

		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{"ok":true}`)
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "b").Status)
		s.finish(t, run.ID, "b", domain.RunStateCompleted, `{"ok":true}`)
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		assert.Equal(t, 1, s.load(t, run.ID).PipelineVersion)
	})

	t.Run("PIPE-054 the database refuses every change of a version", func(t *testing.T) {
		for _, statement := range []string{
			`UPDATE pipeline_versions SET definition = definition || '{"name":"x"}' WHERE pipeline_id = $1`,
			`UPDATE pipeline_versions SET version = version + 10 WHERE pipeline_id = $1`,
			`DELETE FROM pipeline_versions WHERE pipeline_id = $1`,
		} {
			_, err := s.db.Pool.Exec(ctx, statement, run.PipelineID)
			var refused *pgconn.PgError
			require.ErrorAs(t, err, &refused, statement)
			assert.Equal(t, "23001", refused.Code, statement)
		}
	})
}

func TestConform_PROJ037_ArchivedEnvironmentRefusesPipelineRuns(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	scope := projectScope(t, s.project)
	env := &domain.Environment{Name: "old", Slug: "old"}
	require.NoError(t, s.queries.CreateEnvironment(ctx, scope, env))
	job := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
	_, err := s.db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, job.ID, env.ID)
	require.NoError(t, err)
	step := jobStep("a")
	step.JobID = job.ID
	inFlight := s.run(t, jobStep("first"), func() domain.PipelineStep { last := step; last.DependsOn = []string{"first"}; return last }())
	parent := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
	require.NoError(t, testutil.AddPipelineStep(ctx, s.queries, &domain.PipelineStep{
		PipelineID: parent.ID, StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: inFlight.PipelineID,
	}))
	runs := func() (n int) {
		require.NoError(t, s.db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, s.project).Scan(&n))
		return n
	}
	before := runs()

	_, err = s.queries.ArchiveEnvironment(ctx, scope, env.ID)
	require.NoError(t, err)

	t.Run("PROJ-037 a pipeline with a job in the environment starts no run", func(t *testing.T) {
		for _, id := range []string{inFlight.PipelineID, parent.ID} {
			_, err := s.engine.TriggerPipeline(ctx, id, s.project, nil, domain.TriggerManual, nil, nil)
			require.ErrorIs(t, err, domain.ErrEnvironmentArchived)
		}
		assert.Equal(t, before, runs())
	})

	t.Run("PROJ-037 a pipeline with no job in the environment starts", func(t *testing.T) {
		s.run(t, jobStep("a"))
	})

	t.Run("PROJ-037 a run that was there ends", func(t *testing.T) {
		s.finish(t, inFlight.ID, "first", domain.RunStateCompleted, "")
		s.finish(t, inFlight.ID, "a", domain.RunStateFailed, "")
		require.Equal(t, domain.WfStatusFailed, s.status(t, inFlight.ID))
		_, err := s.engine.RetryPipelineRun(ctx, inFlight.ID)
		require.ErrorIs(t, err, domain.ErrEnvironmentArchived)
		require.NotErrorIs(t, err, pipelines.ErrProjectNotRunnable)
	})

	t.Run("PROJ-037 the pipeline starts again when the environment is back", func(t *testing.T) {
		_, err := s.queries.UnarchiveEnvironment(ctx, scope, env.ID)
		require.NoError(t, err)
		_, err = s.engine.TriggerPipeline(ctx, parent.ID, s.project, nil, domain.TriggerManual, nil, nil)
		require.NoError(t, err)
	})
}
