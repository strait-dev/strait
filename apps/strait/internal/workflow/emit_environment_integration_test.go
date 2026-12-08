//go:build integration

package workflow_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestListWorkflowEnvironmentIDs(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	envA, envB := s.environment(t, "a"), s.environment(t, "b")
	jobA, jobB, jobNone := s.jobIn(t, envA), s.jobIn(t, envB), s.jobIn(t, "")

	ids := func(run *domain.WorkflowRun) []string {
		got, err := s.queries.ListWorkflowEnvironmentIDs(ctx, scope, run.WorkflowID, run.WorkflowVersion)
		require.NoError(t, err)
		return got
	}

	t.Run("ENV-EMIT-001 a workflow lists the environment of its step jobs", func(t *testing.T) {
		run := s.run(t, domain.WorkflowStep{StepRef: "one", StepType: domain.WorkflowStepTypeJob, JobID: jobA})
		assert.Equal(t, []string{envA}, ids(run))
	})

	t.Run("ENV-EMIT-002 a job bound to no environment is listed as an empty id", func(t *testing.T) {
		run := s.run(t,
			domain.WorkflowStep{StepRef: "one", StepType: domain.WorkflowStepTypeJob, JobID: jobA},
			domain.WorkflowStep{StepRef: "two", StepType: domain.WorkflowStepTypeJob, JobID: jobNone})
		assert.ElementsMatch(t, []string{envA, ""}, ids(run))
	})

	t.Run("ENV-EMIT-003 a compensation job counts", func(t *testing.T) {
		run := s.run(t, domain.WorkflowStep{StepRef: "one", StepType: domain.WorkflowStepTypeJob, JobID: jobA, CompensationJobID: jobB})
		assert.ElementsMatch(t, []string{envA, envB}, ids(run))
	})

	t.Run("ENV-EMIT-004 the jobs of a sub-workflow count", func(t *testing.T) {
		child := s.run(t, domain.WorkflowStep{StepRef: "inner", StepType: domain.WorkflowStepTypeJob, JobID: jobB})
		run := s.run(t,
			domain.WorkflowStep{StepRef: "one", StepType: domain.WorkflowStepTypeJob, JobID: jobA},
			domain.WorkflowStep{StepRef: "sub", StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: child.WorkflowID})
		assert.ElementsMatch(t, []string{envA, envB}, ids(run))
	})

	t.Run("ENV-EMIT-005 a workflow that runs no job lists nothing", func(t *testing.T) {
		run := s.run(t, domain.WorkflowStep{StepRef: "wait", StepType: domain.WorkflowStepTypeWaitForEvent, EventKey: testutil.ID("k")})
		assert.Empty(t, ids(run))
	})

	t.Run("ENV-EMIT-006 another project reads nothing", func(t *testing.T) {
		run := s.run(t, domain.WorkflowStep{StepRef: "one", StepType: domain.WorkflowStepTypeJob, JobID: jobA})
		other, err := store.NewProjectScope(testutil.ID("other-project"))
		require.NoError(t, err)
		got, err := s.queries.ListWorkflowEnvironmentIDs(ctx, other, run.WorkflowID, run.WorkflowVersion)
		require.NoError(t, err)
		assert.Empty(t, got)
	})
}

// An event_emit_key step wakes the waits of its own environment and no other.
func TestEmitEventEnvironment(t *testing.T) {
	ctx := context.Background()

	// holdingRun starts a workflow that waits for key, next to a job step that
	// keeps the workflow in the environment of heldBy.
	holdingRun := func(t *testing.T, s *timerStack, key, heldBy string) *domain.WorkflowStepRun {
		t.Helper()
		run := s.run(t,
			domain.WorkflowStep{StepRef: "anchor", StepType: domain.WorkflowStepTypeJob, JobID: heldBy},
			domain.WorkflowStep{StepRef: "wait", StepType: domain.WorkflowStepTypeWaitForEvent, EventKey: key, EventTimeoutSecs: 600})
		return s.step(t, run.ID, "wait")
	}
	// emit runs a workflow whose only step emits key and ends that step.
	emit := func(t *testing.T, s *timerStack, key, jobID string) {
		t.Helper()
		run := s.run(t, domain.WorkflowStep{StepRef: "emit", StepType: domain.WorkflowStepTypeJob, JobID: jobID, EventEmitKey: key})
		step := s.step(t, run.ID, "emit")
		require.NoError(t, s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
			ID: step.JobRunID, JobID: jobID, ProjectID: s.project, WorkflowStepRunID: step.ID,
			Status: domain.RunStateCompleted,
		}))
	}
	triggerStatus := func(t *testing.T, s *timerStack, waiting *domain.WorkflowStepRun) string {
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
		assert.Equal(t, domain.StepWaiting, s.step(t, waiting.WorkflowRunID, "wait").Status)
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
