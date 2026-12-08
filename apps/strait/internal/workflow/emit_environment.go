package workflow

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// errNoSingleEnvironment marks a workflow whose jobs span environments: it sits
// in none of them, so an event it emits reaches no wait and no event reaches
// its waits.
var errNoSingleEnvironment = errors.New("jobs span environments")

// emitReachesWait reports whether an event_emit_key step of wfRun may wake the
// wait in trigger: only when both sit in the same environment. A wait or an
// emitter whose environment cannot be told is left alone, so the event is lost
// rather than delivered across an environment boundary. The wait then ends by
// its own timeout.
func (s *StepCallback) emitReachesWait(ctx context.Context, wfRun *domain.WorkflowRun, trigger *domain.EventTrigger) bool {
	scope, err := storepkg.NewProjectScope(wfRun.ProjectID)
	if err != nil {
		s.logger.Error("emit event: invalid project scope", "event_key", trigger.EventKey, "error", err)
		return false
	}

	emitterEnv, err := s.workflowRunEnvironment(ctx, scope, wfRun)
	if err != nil {
		s.logEmitSkipped(wfRun, trigger, "emitter environment", err)
		return false
	}
	waitEnv, err := s.waitEnvironment(ctx, scope, trigger)
	if err != nil {
		s.logEmitSkipped(wfRun, trigger, "wait environment", err)
		return false
	}
	if emitterEnv != waitEnv {
		s.logEmitSkipped(wfRun, trigger, "wait is in another environment", nil)
		return false
	}
	return true
}

func (s *StepCallback) logEmitSkipped(wfRun *domain.WorkflowRun, trigger *domain.EventTrigger, reason string, err error) {
	s.logger.Warn("emit event: wait left waiting",
		"event_key", trigger.EventKey,
		"trigger_id", trigger.ID,
		"project_id", wfRun.ProjectID,
		"workflow_run_id", wfRun.ID,
		"reason", reason,
		"error", err,
	)
}

// waitEnvironment is the environment a wait sits in: that of its job run, or of
// the workflow run it holds up. A trigger row that names an environment must
// agree with it.
func (s *StepCallback) waitEnvironment(ctx context.Context, scope storepkg.ProjectScope, trigger *domain.EventTrigger) (string, error) {
	var env string
	switch trigger.SourceType {
	case domain.EventSourceJobRun:
		var err error
		env, err = s.store.GetRunEnvironmentID(ctx, scope, trigger.JobRunID)
		if err != nil {
			return "", fmt.Errorf("get environment of run %s: %w", trigger.JobRunID, err)
		}
	case domain.EventSourceWorkflowStep:
		waiting, err := s.store.GetWorkflowRun(ctx, trigger.WorkflowRunID)
		if err != nil {
			return "", fmt.Errorf("get workflow run %s: %w", trigger.WorkflowRunID, err)
		}
		if waiting == nil || waiting.ProjectID != trigger.ProjectID {
			return "", fmt.Errorf("workflow run %s is not in the trigger's project", trigger.WorkflowRunID)
		}
		env, err = s.workflowRunEnvironment(ctx, scope, waiting)
		if err != nil {
			return "", err
		}
	default:
		return "", fmt.Errorf("source type %q has no environment", trigger.SourceType)
	}
	if trigger.EnvironmentID != "" && trigger.EnvironmentID != env {
		return "", fmt.Errorf("trigger is bound to environment %s, its source sits in %q", trigger.EnvironmentID, env)
	}
	return env, nil
}

// workflowRunEnvironment is the environment of the jobs a workflow run can run
// ("" for a workflow of project level jobs or of none), or
// errNoSingleEnvironment when they span environments.
func (s *StepCallback) workflowRunEnvironment(ctx context.Context, scope storepkg.ProjectScope, run *domain.WorkflowRun) (string, error) {
	ids, err := s.store.ListWorkflowEnvironmentIDs(ctx, scope, run.WorkflowID, run.WorkflowVersion)
	if err != nil {
		return "", fmt.Errorf("list environments of workflow %s: %w", run.WorkflowID, err)
	}
	switch len(ids) {
	case 0:
		return "", nil
	case 1:
		return ids[0], nil
	default:
		return "", fmt.Errorf("workflow %s: %w", run.WorkflowID, errNoSingleEnvironment)
	}
}
