//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	otelTrace "go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
)

// failedRun is a pipeline run whose first step completed with state of its own
// and whose second step failed.
func (s *timerStack) failedRun(t *testing.T) *domain.PipelineRun {
	t.Helper()
	ctx := context.Background()
	run := s.run(t, jobStep("a"), jobStep("b", "a"))
	a := s.step(t, run.ID, "a")
	require.NoError(t, s.queries.UpsertRunState(ctx, &domain.RunState{
		RunID: a.JobRunID, StateKey: "cursor", Value: json.RawMessage(`7`),
	}))
	require.NoError(t, s.endStep(ctx, a, domain.RunStateCompleted, json.RawMessage(`{"ok":true}`)))
	require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "b"), domain.RunStateFailed, nil))
	require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	return run
}

// footprint is every row a retry writes for the project.
func (s *timerStack) footprint(t *testing.T) (rows struct{ pipelineRuns, stepRuns, jobRuns, state int }) {
	t.Helper()
	require.NoError(t, s.db.Pool.QueryRow(context.Background(), `
		SELECT
			(SELECT count(*) FROM pipeline_runs WHERE project_id = $1),
			(SELECT count(*) FROM pipeline_step_runs s JOIN pipeline_runs w ON w.id = s.pipeline_run_id WHERE w.project_id = $1),
			(SELECT count(*) FROM runs WHERE project_id = $1 AND kind <> 'pipeline'),
			(SELECT count(*) FROM run_state)`, s.project).
		Scan(&rows.pipelineRuns, &rows.stepRuns, &rows.jobRuns, &rows.state))
	return rows
}

// refuseRunState makes every insert of run state fail until the returned function
// is called.
func (s *timerStack) refuseRunState(t *testing.T) func() {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_run_state() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'run state refused'; END $$`)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_run_state BEFORE INSERT ON run_state
		FOR EACH ROW EXECUTE FUNCTION test_refuse_run_state()`)
	require.NoError(t, err)
	allow := func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_run_state() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	return allow
}

// suspend suspends the project of the stack, or lifts its suspension.
func (s *timerStack) suspend(t *testing.T, suspended bool) {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	_, err = s.queries.SetProjectSuspended(context.Background(), scope, suspended)
	require.NoError(t, err)
}

func TestRetryPipelineRunInSuspendedProject(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-229 a retry in a suspended project is refused as a trigger is and writes nothing", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.failedRun(t)
		before := s.footprint(t)
		s.suspend(t, true)

		_, triggerErr := s.engine.TriggerPipeline(ctx, run.PipelineID, s.project, nil, domain.TriggerManual, nil, nil)
		require.ErrorIs(t, triggerErr, pipelines.ErrProjectNotRunnable)
		_, err := s.engine.RetryPipelineRun(ctx, run.ID)

		require.ErrorIs(t, err, pipelines.ErrProjectNotRunnable)
		assert.Equal(t, before, s.footprint(t))

		s.suspend(t, false)
		retry, err := s.engine.RetryPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.StepRunning, s.step(t, retry.ID, "b").Status)
	})
}

func TestRetryPipelineRunIsAtomic(t *testing.T) {
	ctx := context.Background()

	for _, failure := range []struct {
		name   string
		inject func(*testing.T, *timerStack) func()
	}{
		{
			name: "the retried step's job run cannot be created",
			inject: func(t *testing.T, s *timerStack) func() {
				t.Helper()
				return s.refuseRunsOf(t, s.jobID)
			},
		},
		{
			name: "the run state cannot be copied",
			inject: func(t *testing.T, s *timerStack) func() {
				t.Helper()
				return s.refuseRunState(t)
			},
		},
	} {
		t.Run("PIPE-213 a retry that fails partway leaves nothing behind: "+failure.name, func(t *testing.T) {
			s := newTimerStack(t)
			run := s.failedRun(t)
			before := s.footprint(t)
			allow := failure.inject(t, s)

			_, err := s.engine.RetryPipelineRun(ctx, run.ID)

			require.Error(t, err)
			assert.Equal(t, before, s.footprint(t))
			assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
			assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "b").Status)

			allow()
			retry, err := s.engine.RetryPipelineRun(ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.StepRunning, s.step(t, retry.ID, "b").Status)
		})
	}

	t.Run("PIPE-214 a retry keeps the run's definition, tags and trace and carries its state", func(t *testing.T) {
		s := newTimerStack(t)
		wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
		for _, step := range []domain.PipelineStep{jobStep("a"), jobStep("b", "a"), jobStep("skipped", "a")} {
			step.PipelineID, step.JobID = wf.ID, s.jobID
			require.NoError(t, s.queries.CreatePipelineStep(ctx, &step))
		}
		_, err := s.db.Pool.Exec(ctx, `UPDATE pipelines SET tags = '{"team":"billing"}' WHERE id = $1`, wf.ID)
		require.NoError(t, err)
		require.NoError(t, s.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))

		traced := otelTrace.ContextWithSpanContext(ctx, otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
			TraceID: otelTrace.TraceID{1}, SpanID: otelTrace.SpanID{2}, TraceFlags: otelTrace.FlagsSampled,
		}))
		triggered, err := s.engine.TriggerPipeline(traced, wf.ID, s.project, json.RawMessage(`{"n":1}`),
			domain.TriggerManual, []domain.StepOverride{{StepRef: "skipped"}}, nil)
		require.NoError(t, err)
		a := s.step(t, triggered.ID, "a")
		require.NoError(t, s.queries.UpsertRunState(ctx, &domain.RunState{
			RunID: a.JobRunID, StateKey: "cursor", Value: json.RawMessage(`7`),
		}))
		require.NoError(t, s.endStep(ctx, a, domain.RunStateCompleted, json.RawMessage(`{"ok":true}`)))
		require.NoError(t, s.endStep(ctx, s.step(t, triggered.ID, "b"), domain.RunStateFailed, nil))

		original, err := s.queries.GetPipelineRun(ctx, triggered.ID)
		require.NoError(t, err)
		require.NotEmpty(t, original.PipelineSnapshotID)
		require.NotEmpty(t, original.TraceContext)
		_, err = s.db.Pool.Exec(ctx, `UPDATE pipelines SET tags = '{"team":"other"}' WHERE id = $1`, wf.ID)
		require.NoError(t, err)

		retried, err := s.engine.RetryPipelineRun(ctx, original.ID)
		require.NoError(t, err)
		retry, err := s.queries.GetPipelineRun(ctx, retried.ID)
		require.NoError(t, err)

		assert.Equal(t, original.ID, retry.RetryOfRunID)
		assert.Equal(t, original.Tags, retry.Tags)
		assert.Equal(t, original.PipelineVersion, retry.PipelineVersion)
		assert.Equal(t, original.PipelineVersionID, retry.PipelineVersionID)
		assert.Equal(t, original.PipelineSnapshotID, retry.PipelineSnapshotID)
		assert.Equal(t, original.TraceContext, retry.TraceContext)
		assert.JSONEq(t, `{"n":1}`, string(retry.Payload))

		var refs []string
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT array_agg(step_ref ORDER BY step_ref) FROM pipeline_step_runs WHERE pipeline_run_id = $1`, retry.ID).Scan(&refs))
		assert.Equal(t, []string{"a", "b"}, refs, "the step the run left out stays out")
		var cursor string
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT value::text FROM run_state WHERE run_id = $1 AND state_key = 'cursor'`, retry.ID).Scan(&cursor))
		assert.Equal(t, "7", cursor)

		require.NoError(t, s.endStep(ctx, s.step(t, retry.ID, "b"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, retry.ID))
	})
}

func TestRetryPipelineRunWithNothingLeft(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-234 a retry of a run whose steps all completed ends completed", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("a"), jobStep("b", "a"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "a"), domain.RunStateCompleted, json.RawMessage(`{"n":1}`)))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "b"), domain.RunStateCompleted, json.RawMessage(`{"n":2}`)))
		require.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		before := s.footprint(t)

		retry, err := s.engine.RetryPipelineRun(ctx, run.ID)

		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusCompleted, retry.Status)
		stored, err := s.queries.GetPipelineRun(ctx, retry.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusCompleted, stored.Status)
		assert.NotNil(t, stored.FinishedAt)
		assert.Equal(t, domain.StepCompleted, s.step(t, retry.ID, "b").Status)
		assert.JSONEq(t, `{"n":2}`, string(s.step(t, retry.ID, "b").Output))
		assert.Equal(t, before.jobRuns, s.footprint(t).jobRuns, "no step ran again")
	})
}
