package rest

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type CreateCanaryDeploymentRequest struct {
	SourceVersion int                `json:"source_version" validate:"required,min=1"`
	TargetVersion int                `json:"target_version" validate:"required,min=1"`
	TrafficPct    int                `json:"traffic_pct" validate:"min=0,max=100"`
	AutoPromote   *AutoPromoteConfig `json:"auto_promote,omitempty"`
}

// AutoPromoteConfig is when a canary moves on by itself. Times are whole seconds and milliseconds.
type AutoPromoteConfig struct {
	Enabled               bool    `json:"enabled"`
	Steps                 []int   `json:"steps" doc:"The traffic percentages to move through, such as [10, 25, 50, 100]"`
	IntervalSecs          int     `json:"interval_secs" minimum:"0" maximum:"2592000" doc:"How long a step lasts before the canary is checked again"`
	FailureRateThreshold  float64 `json:"failure_rate_threshold" doc:"The highest failure rate of the target, in percent"`
	LatencyP99ThresholdMs int64   `json:"latency_p99_threshold_ms" minimum:"0" maximum:"86400000" doc:"The highest P99 duration of a run of the target"`
}

// stored is the config in the form that the canaries keep and the store reads.
func (c *AutoPromoteConfig) stored() *pipelines.AutoPromoteConfig {
	if c == nil {
		return nil
	}
	return &pipelines.AutoPromoteConfig{
		Enabled: c.Enabled, Steps: c.Steps, Interval: time.Duration(c.IntervalSecs) * time.Second,
		FailureRateThreshold: c.FailureRateThreshold, LatencyP99Threshold: time.Duration(c.LatencyP99ThresholdMs) * time.Millisecond,
	}
}

// publicCanary answers a canary with its auto promote config in the form of a request, never in nanoseconds.
func publicCanary(canary *domain.CanaryDeployment) (*domain.CanaryDeployment, error) {
	if len(noJSONNull(canary.AutoPromote)) == 0 {
		return canary, nil
	}
	var stored pipelines.AutoPromoteConfig
	if err := json.Unmarshal(canary.AutoPromote, &stored); err != nil {
		return nil, internalError("failed to read canary deployment", err)
	}
	public, err := json.Marshal(AutoPromoteConfig{
		Enabled: stored.Enabled, Steps: stored.Steps, IntervalSecs: int(stored.Interval / time.Second),
		FailureRateThreshold: stored.FailureRateThreshold, LatencyP99ThresholdMs: stored.LatencyP99Threshold.Milliseconds(),
	})
	if err != nil {
		return nil, internalError("failed to read canary deployment", err)
	}
	answer := *canary
	answer.AutoPromote = public
	return &answer, nil
}

type CreateCanaryInput struct {
	PipelineID string `path:"pipeline_id"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body CreateCanaryDeploymentRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type CreateCanaryOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleCreateCanaryDeployment(ctx context.Context, input *CreateCanaryInput) (*CreateCanaryOutput, error) {
	req := input.Body

	if err := validateCreateCanaryDeploymentRequest(&req); err != nil {
		return nil, err
	}

	if err := pipelines.ValidateCanaryRequest(input.PipelineID, req.SourceVersion, req.TargetVersion, req.TrafficPct); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requireCanaryEnvironment(ctx, wf.ID, req.SourceVersion, req.TargetVersion); err != nil {
		return nil, err
	}

	canary := &domain.CanaryDeployment{
		PipelineID:    input.PipelineID,
		ProjectID:     wf.ProjectID,
		SourceVersion: req.SourceVersion,
		TargetVersion: req.TargetVersion,
		TrafficPct:    req.TrafficPct,
		Status:        "active",
		AutoPromote:   pipelines.MarshalAutoPromoteConfig(req.AutoPromote.stored()),
	}

	if err := s.pipelineCanaryStore().CreateCanaryDeployment(ctx, canary); err != nil {
		if errors.Is(err, store.ErrCanaryAlreadyActive) {
			return nil, huma.Error409Conflict("an active canary deployment already exists for this pipeline")
		}
		if _, ok := errors.AsType[*store.PipelineLoopError](err); ok {
			return nil, pipelineWriteError(err, wf.Slug, "failed to create canary deployment")
		}
		return nil, internalError("failed to create canary deployment", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentCreated, "canary_deployment", canary.ID, map[string]any{
		fieldPipelineID:  input.PipelineID,
		"source_version": req.SourceVersion,
		"target_version": req.TargetVersion,
		fieldTrafficPct:  req.TrafficPct,
	})

	answer, err := publicCanary(canary)
	if err != nil {
		return nil, err
	}
	return &CreateCanaryOutput{Body: answer}, nil
}

type UpdateCanaryRequest struct {
	TrafficPct int `json:"traffic_pct" validate:"min=0,max=100"`
}

type UpdateCanaryInput struct {
	PipelineID string `path:"pipeline_id"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection probe skips the body.
	Body UpdateCanaryRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type UpdateCanaryOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleUpdateCanaryDeployment(ctx context.Context, input *UpdateCanaryInput) (*UpdateCanaryOutput, error) {
	if err := validateUpdateCanaryRequest(&input.Body); err != nil {
		return nil, err
	}

	scope, err := s.canaryScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, input.PipelineID); err != nil {
		return nil, err
	}

	// Fetch before mutating so we have a snapshot to return.
	canary, err := s.pipelineCanaryStore().GetActiveCanaryDeployment(ctx, scope, input.PipelineID)
	if err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to load canary deployment", err)
	}

	if err := s.pipelineCanaryStore().UpdateCanaryDeploymentTraffic(ctx, scope, input.PipelineID, input.Body.TrafficPct); err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to update canary deployment", err)
	}
	canary.TrafficPct = input.Body.TrafficPct

	if input.Body.TrafficPct >= 100 {
		if err := s.pipelineCanaryStore().CompleteCanaryDeployment(ctx, scope, input.PipelineID, wordCompleted); err != nil {
			return nil, internalError("failed to complete canary deployment", err)
		}
		canary.Status = wordCompleted
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentUpdated, "canary_deployment", input.PipelineID, map[string]any{
		fieldPipelineID: input.PipelineID,
		fieldTrafficPct: input.Body.TrafficPct,
	})

	answer, err := publicCanary(canary)
	if err != nil {
		return nil, err
	}
	return &UpdateCanaryOutput{Body: answer}, nil
}

type RollbackCanaryInput struct {
	PipelineID string `path:"pipeline_id"`
}

// rolledBackCanary says that a canary of a pipeline gets no runs any more.
type rolledBackCanary struct {
	PipelineID string `json:"pipeline_id"`
	TrafficPct int    `json:"traffic_pct"`
	Status     string `json:"status"`
}

type RollbackCanaryOutput struct {
	Body rolledBackCanary
}

func (s *Server) handleRollbackCanaryDeployment(ctx context.Context, input *RollbackCanaryInput) (*RollbackCanaryOutput, error) {
	scope, err := s.canaryScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, input.PipelineID); err != nil {
		return nil, err
	}

	if err := s.pipelineCanaryStore().CompleteCanaryDeployment(ctx, scope, input.PipelineID, "rolled_back"); err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to rollback canary deployment", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentRolledBack, "canary_deployment", input.PipelineID, map[string]any{
		fieldPipelineID: input.PipelineID,
	})

	return &RollbackCanaryOutput{Body: rolledBackCanary{PipelineID: input.PipelineID, Status: "rolled_back"}}, nil
}

type GetCanaryStatusInput struct {
	PipelineID string `path:"pipeline_id"`
}

type GetCanaryStatusOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleGetCanaryStatus(ctx context.Context, input *GetCanaryStatusInput) (*GetCanaryStatusOutput, error) {
	scope, err := s.canaryScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}

	canary, err := s.pipelineCanaryStore().GetActiveCanaryDeployment(ctx, scope, input.PipelineID)
	if err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to load canary deployment", err)
	}

	answer, err := publicCanary(canary)
	if err != nil {
		return nil, err
	}
	return &GetCanaryStatusOutput{Body: answer}, nil
}

// requireCanaryEnvironment checks the pipeline as it is and each version the
// new canary would send traffic to.
func (s *Server) requireCanaryEnvironment(ctx context.Context, pipelineID string, versions ...int) error {
	if err := s.requirePipelineEnvironment(ctx, pipelineID); err != nil {
		return err
	}
	for _, version := range versions {
		err := s.startTargets().CheckRunEnvironment(ctx, accessActor(ctx), pipelineID, version)
		if err != nil {
			return startEnvironmentError(err, "pipeline not found")
		}
	}
	return nil
}

// canaryScope is the project of a pipeline the caller may reach.
func (s *Server) canaryScope(ctx context.Context, pipelineID string) (store.ProjectScope, error) {
	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(wf.ProjectID)
}
