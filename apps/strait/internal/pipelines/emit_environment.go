package pipelines

import (
	"context"
	"fmt"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// A wait records the environment it sits in when it is created, and an
// event_emit_key step wakes only a wait recorded in the environment the step sits
// in. A pipeline sits in the environment of the jobs it can run. One whose jobs
// span environments, or that runs no job, sits in none, and so does a job in no
// environment: a wait in none is woken only by a step in none.

// environmentOfJobs is the environment a pipeline sits in, given the
// environments of its jobs ("" for a job in none).
func environmentOfJobs(ids []string) string {
	if len(ids) == 1 {
		return ids[0]
	}
	return ""
}

// emitReachesWait reports whether an event_emit_key step of wfRun may wake the
// wait in trigger: only when the wait is recorded in the environment the
// pipeline of the step sits in. An environment that cannot be read leaves the
// wait alone, so the event is lost rather than delivered across an environment
// boundary. The wait then ends by its own timeout.
func (s *StepCallback) emitReachesWait(ctx context.Context, wfRun *domain.PipelineRun, trigger *domain.EventTrigger) bool {
	scope, err := storepkg.NewProjectScope(wfRun.ProjectID)
	if err != nil {
		s.logger.Error("emit event: invalid project scope", "event_key", trigger.EventKey, "error", err)
		return false
	}
	ids, err := s.store.ListPipelineEnvironmentIDs(ctx, scope, wfRun.PipelineID, wfRun.PipelineVersion)
	if err != nil {
		s.logEmitSkipped(wfRun, trigger, "emitter environment", fmt.Errorf("list environments of pipeline %s: %w", wfRun.PipelineID, err))
		return false
	}
	if environmentOfJobs(ids) != trigger.EnvironmentID {
		s.logEmitSkipped(wfRun, trigger, "wait is in another environment", nil)
		return false
	}
	return true
}

func (s *StepCallback) logEmitSkipped(wfRun *domain.PipelineRun, trigger *domain.EventTrigger, reason string, err error) {
	s.logger.Warn("emit event: wait left waiting",
		"event_key", trigger.EventKey,
		"trigger_id", trigger.ID,
		"project_id", wfRun.ProjectID,
		"pipeline_run_id", wfRun.ID,
		"reason", reason,
		"error", err,
	)
}

// waitEnvironment is the environment a wait of wfRun is recorded in.
func (e *PipelineEngine) waitEnvironment(ctx context.Context, wfRun *domain.PipelineRun) (string, error) {
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return "", err
	}
	ids, err := e.store.ListPipelineEnvironmentIDs(ctx, scope, wfRun.PipelineID, wfRun.PipelineVersion)
	if err != nil {
		return "", fmt.Errorf("list environments of pipeline %s: %w", wfRun.PipelineID, err)
	}
	return environmentOfJobs(ids), nil
}
