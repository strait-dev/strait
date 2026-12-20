package rest

import (
	"context"
	"fmt"
	"time"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/pipelines"
)

const (
	// stepTimesTTL is how long the step times of a pipeline are reused, and
	// runEstimateTTL the estimate of one run, which a client may ask for often.
	stepTimesTTL      = time.Minute
	runEstimateTTL    = 10 * time.Second
	estimateCacheSize = 10_000
)

// pipelineEstimates remembers how long the steps of pipelines take and when runs should
// end. An estimate is only as good as the past runs behind it, so being seconds late
// costs nothing, and no other process has to hear of a change.
type pipelineEstimates struct {
	stepTimes *straitcache.Tier[string, map[string]time.Duration]
	runs      *straitcache.Tier[string, time.Time]
}

func newPipelineEstimates() *pipelineEstimates {
	return &pipelineEstimates{
		stepTimes: straitcache.NewTier(straitcache.TierConfig[string, map[string]time.Duration]{
			Name: "api_pipeline_step_times", Consistency: straitcache.BoundedStaleness,
			MaximumSize: estimateCacheSize, TTL: stepTimesTTL, DisableL2: true,
		}),
		runs: straitcache.NewTier(straitcache.TierConfig[string, time.Time]{
			Name: "api_pipeline_run_estimates", Consistency: straitcache.BoundedStaleness,
			MaximumSize: estimateCacheSize, TTL: runEstimateTTL, DisableL2: true,
		}),
	}
}

func (e *pipelineEstimates) close() {
	e.stepTimes.Close()
	e.runs.Close()
}

// typicalStepTimes is how long the steps of a pipeline took in the last runs the caller
// can see. The map is shared: callers only read it.
func (s *Server) typicalStepTimes(ctx context.Context, projectID, pipelineID string) (map[string]time.Duration, error) {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	load := func(ctx context.Context, _ string) (map[string]time.Duration, error) {
		return s.pipelineRunStore().ListTypicalStepTimes(ctx, scope, pipelineID)
	}
	if s.pipelineEstimates == nil {
		return load(ctx, "")
	}
	return s.pipelineEstimates.stepTimes.Get(ctx, projectID+"/"+environmentIDFromContext(ctx)+"/"+pipelineID, load)
}

// expectedCompletion is when a running pipeline run the caller may read should end, or
// nil when nothing tells. It is worked out when somebody asks, never while a step moves.
func (s *Server) expectedCompletion(ctx context.Context, run *domain.PipelineRun) (*time.Time, error) {
	if run.Status != domain.WfStatusRunning {
		return nil, nil //nolint:nilnil // only a running run has an estimate
	}
	load := func(ctx context.Context, _ string) (time.Time, error) { return s.estimateRun(ctx, run) }
	var (
		expected time.Time
		err      error
	)
	if s.pipelineEstimates == nil {
		expected, err = load(ctx, "")
	} else {
		expected, err = s.pipelineEstimates.runs.Get(ctx, run.ProjectID+"/"+environmentIDFromContext(ctx)+"/"+run.ID, load)
	}
	if err != nil || expected.IsZero() {
		return nil, err
	}
	return &expected, nil
}

// estimateRun is the estimate of a run, and the zero time when nothing tells.
func (s *Server) estimateRun(ctx context.Context, run *domain.PipelineRun) (time.Time, error) {
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return time.Time{}, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, run.PipelineID, run.PipelineVersion)
	if err != nil {
		return time.Time{}, fmt.Errorf("load pipeline steps: %w", err)
	}
	stepRuns, err := s.pipelineRunStore().ListStepProgressScoped(ctx, scope, run.ID)
	if err != nil {
		return time.Time{}, err
	}
	typical, err := s.typicalStepTimes(ctx, run.ProjectID, run.PipelineID)
	if err != nil {
		return time.Time{}, err
	}
	expected := pipelines.ExpectedCompletion(run, steps, stepRuns, typical, time.Now())
	if expected == nil {
		return time.Time{}, nil
	}
	return *expected, nil
}
