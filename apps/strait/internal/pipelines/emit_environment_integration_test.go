//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// environment creates an environment in the stack's project.
func (s *timerStack) environment(t *testing.T, slug string) string {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	env := &domain.Environment{ID: testutil.ID("env-" + slug), ProjectID: s.project, Name: slug, Slug: slug}
	require.NoError(t, s.queries.CreateEnvironment(context.Background(), scope, env))
	return env.ID
}

// jobIn creates a job bound to an environment, or to none for "".
func (s *timerStack) jobIn(t *testing.T, environmentID string) string {
	t.Helper()
	ctx := context.Background()
	job := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
	if environmentID != "" {
		_, err := s.db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, job.ID, environmentID)
		require.NoError(t, err)
	}
	return job.ID
}

func TestConform_ListPipelineEnvironmentIDs(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	envA, envB := s.environment(t, "a"), s.environment(t, "b")
	jobA, jobB, jobNone := s.jobIn(t, envA), s.jobIn(t, envB), s.jobIn(t, "")

	ids := func(run *domain.PipelineRun) []string {
		got, err := s.queries.ListPipelineEnvironmentIDs(ctx, scope, run.PipelineID, run.PipelineVersion)
		require.NoError(t, err)
		return got
	}

	t.Run("ENV-EMIT-001 a pipeline lists the environment of its step jobs", func(t *testing.T) {
		run := s.run(t, domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: jobA})
		assert.Equal(t, []string{envA}, ids(run))
	})

	t.Run("ENV-EMIT-002 a job bound to no environment is listed as an empty id", func(t *testing.T) {
		run := s.run(t,
			domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: jobA},
			domain.PipelineStep{StepRef: "two", StepType: domain.PipelineStepTypeJob, JobID: jobNone})
		assert.ElementsMatch(t, []string{envA, ""}, ids(run))
	})

	t.Run("ENV-EMIT-003 a compensation job counts", func(t *testing.T) {
		run := s.run(t, domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: jobA, CompensationJobID: jobB})
		assert.ElementsMatch(t, []string{envA, envB}, ids(run))
	})

	t.Run("ENV-EMIT-004 the jobs of a sub-pipeline count", func(t *testing.T) {
		child := s.run(t, domain.PipelineStep{StepRef: "inner", StepType: domain.PipelineStepTypeJob, JobID: jobB})
		run := s.run(t,
			domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: jobA},
			domain.PipelineStep{StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: child.PipelineID})
		assert.ElementsMatch(t, []string{envA, envB}, ids(run))
	})

	t.Run("ENV-EMIT-005 a pipeline that runs no job lists nothing", func(t *testing.T) {
		run := s.run(t, domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: testutil.ID("k")})
		assert.Empty(t, ids(run))
	})

	t.Run("ENV-EMIT-006 another project reads nothing", func(t *testing.T) {
		run := s.run(t, domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: jobA})
		other, err := store.NewProjectScope(testutil.ID("other-project"))
		require.NoError(t, err)
		got, err := s.queries.ListPipelineEnvironmentIDs(ctx, other, run.PipelineID, run.PipelineVersion)
		require.NoError(t, err)
		assert.Empty(t, got)
	})
}

// An event_emit_key step wakes the waits of its own environment and no other.
func TestConform_EmitEventEnvironment(t *testing.T) {
	ctx := context.Background()

	// holdingRun starts a pipeline that waits for key, next to a job step that
	// keeps the pipeline in the environment of heldBy.
	holdingRun := func(t *testing.T, s *timerStack, key, heldBy string) *domain.PipelineStepRun {
		t.Helper()
		run := s.run(t,
			domain.PipelineStep{StepRef: "anchor", StepType: domain.PipelineStepTypeJob, JobID: heldBy},
			domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: key, EventTimeoutSecs: 600})
		return s.step(t, run.ID, "wait")
	}
	// emit runs a pipeline whose only step emits key and ends that step.
	emit := func(t *testing.T, s *timerStack, key, jobID string) {
		t.Helper()
		run := s.run(t, domain.PipelineStep{StepRef: "emit", StepType: domain.PipelineStepTypeJob, JobID: jobID, EventEmitKey: key})
		step := s.step(t, run.ID, "emit")
		require.NoError(t, s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
			ID: step.JobRunID, JobID: jobID, ProjectID: s.project, PipelineStepRunID: step.ID,
			Status: domain.RunStateCompleted,
		}))
		s.deliver(t)
	}
	triggerStatus := func(t *testing.T, s *timerStack, waiting *domain.PipelineStepRun) string {
		t.Helper()
		trigger, err := s.queries.GetEventTriggerByStepRunID(ctx, waiting.ID)
		require.NoError(t, err)
		require.NotNil(t, trigger)
		return trigger.Status
	}

	t.Run("ENV-EMIT-010 a step does not wake a wait in another environment", func(t *testing.T) {
		s := newTimerStack(t)
		envA, envB := s.environment(t, "a"), s.environment(t, "b")
		waiting := holdingRun(t, s, "release", s.jobIn(t, envB))

		emit(t, s, "release", s.jobIn(t, envA))

		assert.Equal(t, domain.EventTriggerStatusWaiting, triggerStatus(t, s, waiting))
		assert.Equal(t, domain.StepWaiting, s.step(t, waiting.PipelineRunID, "wait").Status)
	})

	t.Run("ENV-EMIT-011 a step wakes a wait in its own environment", func(t *testing.T) {
		s := newTimerStack(t)
		envB := s.environment(t, "b")
		waiting := holdingRun(t, s, "release", s.jobIn(t, envB))

		emit(t, s, "release", s.jobIn(t, envB))

		assert.Equal(t, domain.EventTriggerStatusReceived, triggerStatus(t, s, waiting))
	})

	t.Run("ENV-EMIT-012 a project level step wakes a project level wait", func(t *testing.T) {
		s := newTimerStack(t)
		waiting := holdingRun(t, s, "release", s.jobIn(t, ""))

		emit(t, s, "release", s.jobIn(t, ""))

		assert.Equal(t, domain.EventTriggerStatusReceived, triggerStatus(t, s, waiting))
	})

	t.Run("ENV-EMIT-013 a project level step does not wake a wait in an environment", func(t *testing.T) {
		s := newTimerStack(t)
		envB := s.environment(t, "b")
		waiting := holdingRun(t, s, "release", s.jobIn(t, envB))

		emit(t, s, "release", s.jobIn(t, ""))

		assert.Equal(t, domain.EventTriggerStatusWaiting, triggerStatus(t, s, waiting))
	})
}

// A wait records the environment its pipeline sits in when it is created.
func TestConform_WaitRecordsEnvironment(t *testing.T) {
	ctx := context.Background()
	recorded := func(t *testing.T, s *timerStack, run *domain.PipelineRun, ref string) string {
		t.Helper()
		var env string
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT COALESCE(t.environment_id::text, '') FROM run_waits t
			 JOIN pipeline_step_runs sr ON sr.id = t.pipeline_step_run_id
			 WHERE sr.pipeline_run_id = $1 AND sr.step_ref = $2`, run.ID, ref).Scan(&env))
		return env
	}
	waitStep := domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "k", EventTimeoutSecs: 600}
	sleepStep := domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 600}

	t.Run("ENV-EMIT-014 a wait of a pipeline in one environment records it", func(t *testing.T) {
		s := newTimerStack(t)
		env := s.environment(t, "a")
		wait := waitStep
		wait.EventKey = testutil.ID("k")
		run := s.run(t, domain.PipelineStep{StepRef: "anchor", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, env)}, wait, sleepStep)

		assert.Equal(t, env, recorded(t, s, run, "wait"))
		assert.Equal(t, env, recorded(t, s, run, "nap"))
	})

	t.Run("ENV-EMIT-015 a wait of a pipeline that spans environments records none", func(t *testing.T) {
		s := newTimerStack(t)
		wait := waitStep
		wait.EventKey = testutil.ID("k")
		run := s.run(t,
			domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, s.environment(t, "a"))},
			domain.PipelineStep{StepRef: "two", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, s.environment(t, "b"))},
			wait)

		assert.Empty(t, recorded(t, s, run, "wait"))
	})

	t.Run("ENV-EMIT-016 a wait of a pipeline that runs no job records none", func(t *testing.T) {
		s := newTimerStack(t)
		wait := waitStep
		wait.EventKey = testutil.ID("k")
		run := s.run(t, wait)

		assert.Empty(t, recorded(t, s, run, "wait"))
	})
}

// A wait of a job run is held to the environment recorded on it.
func TestConform_EmitEventEnvironmentJobRunWait(t *testing.T) {
	ctx := context.Background()
	waitingRun := func(t *testing.T, s *timerStack, key, env string) *domain.EventTrigger {
		t.Helper()
		job, err := s.queries.GetJob(ctx, s.jobIn(t, env))
		require.NoError(t, err)
		running := domain.RunStateRunning
		run := testutil.MustCreateRun(t, ctx, s.queries, job, &testutil.RunOpts{Status: &running})
		require.NoError(t, s.queries.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
		now := time.Now()
		trigger := &domain.EventTrigger{
			ID: testutil.ID("jr-wait"), EventKey: key, ProjectID: s.project, EnvironmentID: env,
			SourceType: domain.EventSourceJobRun, JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting,
			TimeoutSecs: 600, RequestedAt: now, ExpiresAt: now.Add(10 * time.Minute), TriggerType: "event",
		}
		require.NoError(t, s.queries.CreateEventTrigger(ctx, trigger))
		return trigger
	}
	emit := func(t *testing.T, s *timerStack, key, jobID string) {
		t.Helper()
		run := s.run(t, domain.PipelineStep{StepRef: "emit", StepType: domain.PipelineStepTypeJob, JobID: jobID, EventEmitKey: key})
		step := s.step(t, run.ID, "emit")
		require.NoError(t, s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
			ID: step.JobRunID, JobID: jobID, ProjectID: s.project, PipelineStepRunID: step.ID, Status: domain.RunStateCompleted,
		}))
		s.deliver(t)
	}
	status := func(t *testing.T, s *timerStack, key string) string {
		t.Helper()
		trigger, err := s.queries.GetEventTriggerByEventKeyForProject(ctx, key, s.project)
		require.NoError(t, err)
		return trigger.Status
	}

	t.Run("ENV-EMIT-017 a step does not wake the wait of a run in another environment", func(t *testing.T) {
		s := newTimerStack(t)
		prod, staging := s.environment(t, "prod"), s.environment(t, "staging")
		key := testutil.ID("order-42")
		waitingRun(t, s, key, prod)

		emit(t, s, key, s.jobIn(t, staging))

		assert.Equal(t, domain.EventTriggerStatusWaiting, status(t, s, key))
	})

	t.Run("ENV-EMIT-018 a step wakes the wait of a run in its own environment", func(t *testing.T) {
		s := newTimerStack(t)
		prod := s.environment(t, "prod")
		key := testutil.ID("order-42")
		waitingRun(t, s, key, prod)

		emit(t, s, key, s.jobIn(t, prod))

		assert.Equal(t, domain.EventTriggerStatusReceived, status(t, s, key))
	})
}

// A wait that sits in no environment is resolved only by a step that sits in none.
func TestConform_EmitEventEnvironmentNone(t *testing.T) {
	ctx := context.Background()
	// A pipeline with two environments sits in none.
	s := newTimerStack(t)
	envA, envB := s.environment(t, "a"), s.environment(t, "b")
	spanning := func(t *testing.T, tail domain.PipelineStep) *domain.PipelineRun {
		t.Helper()
		return s.run(t,
			domain.PipelineStep{StepRef: "one", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, envA)},
			domain.PipelineStep{StepRef: "two", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, envB)},
			tail)
	}
	emitFrom := func(t *testing.T, key string, steps ...domain.PipelineStep) {
		t.Helper()
		run := s.run(t, steps...)
		step := s.step(t, run.ID, "emit")
		require.NoError(t, s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
			ID: step.JobRunID, JobID: steps[0].JobID, ProjectID: s.project, PipelineStepRunID: step.ID, Status: domain.RunStateCompleted,
		}))
		s.deliver(t)
	}
	trigger := func(t *testing.T, waiting *domain.PipelineStepRun) string {
		t.Helper()
		got, err := s.queries.GetEventTriggerByStepRunID(ctx, waiting.ID)
		require.NoError(t, err)
		return got.Status
	}

	key := testutil.ID("mixed")
	run := spanning(t, domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: key, EventTimeoutSecs: 600})
	waiting := s.step(t, run.ID, "wait")

	t.Run("ENV-EMIT-019 a step in one environment does not resolve it", func(t *testing.T) {
		emitFrom(t, key, domain.PipelineStep{StepRef: "emit", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, envA), EventEmitKey: key})
		assert.Equal(t, domain.EventTriggerStatusWaiting, trigger(t, waiting))
	})

	t.Run("ENV-EMIT-019 a step in no environment resolves it", func(t *testing.T) {
		emitFrom(t, key, domain.PipelineStep{StepRef: "emit", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, ""), EventEmitKey: key})
		assert.Equal(t, domain.EventTriggerStatusReceived, trigger(t, waiting))
	})
}

// The event and the end of its step are one change: an event that cannot be stored leaves the step as it was, and
// the next report of the same end completes the step and sends the event.
func TestConform_EmitEventStoreError_PIPE081(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	key := testutil.ID("release")
	waiting := s.run(t, waitStep("wait", key))
	run := s.run(t, domain.PipelineStep{StepRef: "emit", StepType: domain.PipelineStepTypeJob, EventEmitKey: key})
	step := s.step(t, run.ID, "emit")
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_event() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'event refused'; END $$`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_event() CASCADE`)
		assert.NoError(t, err)
	})
	_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_event BEFORE INSERT ON events
		FOR EACH ROW EXECUTE FUNCTION test_refuse_event()`)
	require.NoError(t, err)

	require.ErrorContains(t, s.endStep(ctx, step, domain.RunStateCompleted, nil), "event refused")
	assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "emit").Status, "the step has not failed")
	assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))

	_, err = s.db.Pool.Exec(ctx, `DROP FUNCTION test_refuse_event() CASCADE`)
	require.NoError(t, err)
	require.NoError(t, s.endStep(ctx, step, domain.RunStateCompleted, nil))
	s.deliver(t)
	assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "emit").Status)
	assert.Equal(t, domain.StepCompleted, s.step(t, waiting.ID, "wait").Status)
	assert.Equal(t, 1, s.countRows(t, `SELECT count(*) FROM events WHERE project_id = $1 AND event_key = $2`, s.project, key))
}
