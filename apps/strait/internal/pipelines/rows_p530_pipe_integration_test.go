//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// PIPE-083: a failed step under fail_workflow ends its run, and cancels the steps left, the job
// runs in flight and, through the run above it, that run's step.
func TestConform_FailWorkflowEndsTheRun_PIPE083(t *testing.T) {
	for name, policy := range map[string]domain.FailurePolicy{
		"no policy":     "",
		"fail_pipeline": domain.FailPipeline,
	} {
		t.Run("PIPE-083 "+name+" ends the run failed and cancels the steps left", func(t *testing.T) {
			s := newTimerStack(t)
			first := jobStep("first")
			first.OnFailure = policy
			run := s.run(t, first, jobStep("busy"), jobStep("after", "first"))

			s.finish(t, run.ID, "first", domain.RunStateFailed, "")

			assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
			assert.Equal(t, map[string]domain.StepRunStatus{
				"first": domain.StepFailed, "busy": domain.StepCanceled, "after": domain.StepCanceled,
			}, s.stepStatuses(t, run.ID))
		})
	}

	t.Run("PIPE-083 the job runs in flight are canceled", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("busy"))
		busy := s.step(t, run.ID, "busy").JobRunID
		s.begin(t, busy, time.Hour)

		s.finish(t, run.ID, "first", domain.RunStateFailed, "")

		assert.Equal(t, domain.RunStateCanceled, s.runState(t, busy))
	})

	t.Run("PIPE-083 a queued job run is canceled and never claimed, and one that ended does not change", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("done"), jobStep("waiting"))
		waiting := s.step(t, run.ID, "waiting").JobRunID
		done := s.step(t, run.ID, "done").JobRunID
		s.finish(t, run.ID, "done", domain.RunStateCompleted, `{"ok":true}`)
		before, err := s.queries.GetRun(context.Background(), done)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateQueued, s.runState(t, waiting))

		s.finish(t, run.ID, "first", domain.RunStateFailed, "")

		assert.Equal(t, domain.RunStateCanceled, s.runState(t, waiting))
		err = s.queries.UpdateRunStatus(context.Background(), waiting, domain.RunStateQueued, domain.RunStateRunning,
			map[string]any{"started_at": time.Now()})
		require.Error(t, err, "a canceled job run is not claimed")
		assert.Equal(t, domain.RunStateCanceled, s.runState(t, waiting))

		after, err := s.queries.GetRun(context.Background(), done)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, after.Status)
		assert.Equal(t, before.FinishedAt, after.FinishedAt)
		assert.JSONEq(t, string(before.Result), string(after.Result))
		assert.Equal(t, domain.StepCompleted, s.stepStatuses(t, run.ID)["done"])
		assert.Equal(t, domain.StepCanceled, s.stepStatuses(t, run.ID)["waiting"])
	})

	t.Run("PIPE-083 the run above is told: its step fails and its own policy applies", func(t *testing.T) {
		s := newTimerStack(t)
		inner := s.run(t, jobStep("work"), jobStep("busy"))
		parent := s.run(t, domain.PipelineStep{
			StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: inner.PipelineID,
		}, jobStep("next", "sub"))
		child := s.childOf(t, parent.ID)

		s.finish(t, child.ID, "work", domain.RunStateFailed, "")

		assert.Equal(t, domain.WfStatusFailed, s.status(t, child.ID))
		assert.Equal(t, domain.StepCanceled, s.step(t, child.ID, "busy").Status)
		assert.Equal(t, domain.StepFailed, s.step(t, parent.ID, "sub").Status)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, parent.ID))
		assert.Equal(t, domain.StepCanceled, s.step(t, parent.ID, "next").Status)
	})
}

// PIPE-192: a trigger that fails after its run row was written leaves no run, no step run, no
// job run, no event and no timer behind, and the next trigger works.
func TestConform_FailedTriggerLeavesNothing_PIPE192(t *testing.T) {
	ctx := context.Background()
	left := func(t *testing.T, s *timerStack) map[string]int {
		t.Helper()
		count := func(query string) int {
			var n int
			require.NoError(t, s.db.Pool.QueryRow(ctx, query, s.project).Scan(&n))
			return n
		}
		return map[string]int{
			"runs":      count(`SELECT count(*) FROM runs WHERE project_id = $1`),
			"step runs": count(`SELECT count(*) FROM pipeline_step_runs WHERE $1::text IS NOT NULL`),
			"events":    count(`SELECT count(*) FROM event_outbox WHERE project_id = $1`),
			"timers":    count(`SELECT count(*) FROM timers WHERE project_id = $1`),
		}
	}
	define := func(t *testing.T, s *timerStack) string {
		t.Helper()
		wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
		for _, step := range []domain.PipelineStep{jobStep("a"), jobStep("b", "a")} {
			step.PipelineID, step.JobID = wf.ID, s.jobID
			require.NoError(t, testutil.AddPipelineStep(ctx, s.queries, &step))
		}
		return wf.ID
	}

	for name, refuse := range map[string]func(*testing.T, *timerStack) func(){
		"a step run is refused": func(t *testing.T, s *timerStack) func() {
			t.Helper()
			_, err := s.db.Pool.Exec(ctx, `
				CREATE FUNCTION test_refuse_step_run() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'step run refused'; END $$`)
			require.NoError(t, err)
			_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_step_run BEFORE INSERT ON pipeline_step_runs
				FOR EACH ROW EXECUTE FUNCTION test_refuse_step_run()`)
			require.NoError(t, err)
			return func() {
				_, err := s.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS test_refuse_step_run() CASCADE`)
				assert.NoError(t, err)
			}
		},
		"the job run of the first step is refused": func(t *testing.T, s *timerStack) func() {
			t.Helper()
			return s.refuseRunsOf(t, s.jobID)
		},
	} {
		t.Run("PIPE-192 "+name, func(t *testing.T) {
			s := newTimerStack(t)
			pipelineID := define(t, s)
			before := left(t, s)
			allow := refuse(t, s)

			_, err := s.engine.TriggerPipeline(ctx, pipelineID, s.project, nil, domain.TriggerManual, nil, nil)

			require.Error(t, err)
			assert.Equal(t, before, left(t, s), "nothing of the failed trigger is left")

			allow()
			run, err := s.engine.TriggerPipeline(ctx, pipelineID, s.project, nil, domain.TriggerManual, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "a").Status)
			assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "a").ID))
		})
	}
}

// PIPE-051: a step result is kept whole in the row of its step, at 256 KB, above it and at
// 5 MB, and the next step still receives it. A job run that is a step cannot end with a
// reference to a value kept elsewhere (worker/run_values_test.go).
func TestConform_StepResultOfAnySizeReachesTheNextStep_PIPE051(t *testing.T) {
	for name, size := range map[string]int{
		"at the inline limit":    domain.InlineValueLimit - len(`{"blob":""}`),
		"above the inline limit": domain.InlineValueLimit + 1,
		"5 MB":                   5 << 20,
	} {
		t.Run("PIPE-051 a result "+name+" is kept and the next step gets it", func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, jobStep("big"), jobStep("next", "big"))
			result := `{"blob":"` + strings.Repeat("x", size) + `"}`

			s.finish(t, run.ID, "big", domain.RunStateCompleted, result)

			assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "big").Status)
			var kept struct {
				Blob string `json:"blob"`
			}
			require.NoError(t, json.Unmarshal(s.step(t, run.ID, "big").Output, &kept))
			assert.Len(t, kept.Blob, size, "the whole result is the output of the step")
			next := s.step(t, run.ID, "next")
			require.NotEmpty(t, next.JobRunID)
			var payload int
			require.NoError(t, s.db.Pool.QueryRow(context.Background(),
				`SELECT length(payload::text) FROM runs WHERE id = $1`, next.JobRunID).Scan(&payload))
			assert.GreaterOrEqual(t, payload, size, "the job run of the next step carries the result")
		})
	}
}
