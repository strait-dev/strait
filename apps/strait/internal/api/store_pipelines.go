package api

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the pipelines area: definitions, pipeline runs and canaries.

// PipelineStore is what the handlers of pipeline definitions, versions and policies
// need.
type PipelineStore interface {
	CreatePipeline(ctx context.Context, w *domain.Pipeline, steps ...domain.PipelineStep) error
	GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error)
	GetPipelineScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Pipeline, error)
	GetPipelineBySlug(ctx context.Context, projectID, slug string) (*domain.Pipeline, error)
	ListPipelinesScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error)
	ListPipelinesByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error)
	UpdatePipeline(ctx context.Context, w *domain.Pipeline) error
	DeletePipeline(ctx context.Context, id string) error
	PublishPipeline(ctx context.Context, w *domain.Pipeline, steps []domain.PipelineStep) error
	CheckPipelineLoop(ctx context.Context, scope store.ProjectScope, pipelineID string, steps []domain.PipelineStep) error
	GetPipelineDraft(ctx context.Context, scope store.ProjectScope, pipelineID string) (*domain.PipelineDraft, error)
	SavePipelineDraft(ctx context.Context, scope store.ProjectScope, draft *domain.PipelineDraft) error
	DeletePipelineDraft(ctx context.Context, scope store.ProjectScope, pipelineID string) error
	PublishPipelineDraft(ctx context.Context, draft *domain.PipelineDraft, w *domain.Pipeline, steps []domain.PipelineStep) error
	ListStepsByPipelineScoped(ctx context.Context, scope store.ProjectScope, pipelineID string) ([]domain.PipelineStep, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
	ListPipelineVersionsScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, limit int) ([]domain.PipelineVersion, error)
	GetPipelineVersionByVersionIDScoped(ctx context.Context, scope store.ProjectScope, pipelineID, versionID string) (*domain.PipelineVersion, error)
	ListActivePipelineVersionsScoped(ctx context.Context, scope store.ProjectScope, pipelineID string) ([]store.ActiveVersion, error)
	UpsertPipelinePolicy(ctx context.Context, p *domain.PipelinePolicy) error
	GetPipelinePolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.PipelinePolicy, error)
	CountActivePipelineRunsByVersion(ctx context.Context, pipelineID, versionID string) (int, error)
	CountRunningPipelineRuns(ctx context.Context, pipelineID string) (int, error)
	GetJobCostEstimateScoped(ctx context.Context, scope store.ProjectScope, jobID string) (*domain.JobCostEstimate, error)
	CreatePipelineSimulation(ctx context.Context, scope store.ProjectScope, sim *domain.PipelineSimulation) error
	GetPipelineSimulationScoped(ctx context.Context, scope store.ProjectScope, pipelineID, id string) (*domain.PipelineSimulation, error)
	GetSharedPipelineSimulation(ctx context.Context, scope store.ProjectScope, tokenHash string) (*domain.PipelineSimulation, error)
	SharePipelineSimulation(ctx context.Context, scope store.ProjectScope, pipelineID, id, tokenHash string, ttl time.Duration) (time.Time, error)
	RevokePipelineSimulationShare(ctx context.Context, scope store.ProjectScope, pipelineID, id string) error
}

// PipelineRunStore is what the pipeline run handlers need: runs, step runs,
// approvals and the events that used up their retries.
type PipelineRunStore interface {
	pipelineUndoStore
	GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error)
	GetPipelineRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineRun, error)
	ListPipelineRunsScoped(ctx context.Context, scope store.TenantScope, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error)
	ListPipelineRunsByProjectScoped(ctx context.Context, scope store.TenantScope, status *domain.PipelineRunStatus, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error)
	ListPipelineRunsByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error)
	ListStepRunsByPipelineRunScoped(ctx context.Context, scope store.TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error)
	CreatePipelineRunLabels(ctx context.Context, pipelineRunID string, labels map[string]string) error
	ListPipelineRunLabels(ctx context.Context, pipelineRunID string) (map[string]string, error)
	UpdatePipelineRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	UpdateStepRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error
	GetStepRunByPipelineRunAndRefScoped(ctx context.Context, scope store.ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error)
	ListPipelineStepDecisions(
		ctx context.Context,
		pipelineRunID, stepRef, decisionType string,
		limit int,
		cursor *domain.PageCursor,
	) ([]domain.PipelineStepDecision, error)
	ListTypicalStepTimes(ctx context.Context, scope store.TenantScope, pipelineID string) (map[string]time.Duration, error)
	ListStepProgressScoped(ctx context.Context, scope store.ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error)
	ListRunCostsScoped(ctx context.Context, scope store.ProjectScope, runIDs []string) (map[string]int64, error)
	GetPipelineStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.PipelineStepApproval, error)
	UpdatePipelineStepApproval(ctx context.Context, id string, status string, approvedBy string, approvedAt *time.Time, errMsg string) error
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope store.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelJobRunsByPipelineRunScoped(ctx context.Context, scope store.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	LockPipelineRunLimits(ctx context.Context, scope store.ProjectScope, pipelineIDs []string) error
	MarkJobRunsPausedByPipelineRun(ctx context.Context, pipelineRunID string) (int64, error)
	RequeuePausedJobRuns(ctx context.Context, pipelineRunID string) (int64, error)
	ListPipelineDeadLetters(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.PipelineDeadLetter, error)
	ReplayPipelineDeadLetter(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineDeadLetter, error)
}

// PipelineCanaryStore is what the pipeline canary handlers need.
type PipelineCanaryStore interface {
	CreateCanaryDeployment(ctx context.Context, canary *domain.CanaryDeployment) error
	GetActiveCanaryDeployment(ctx context.Context, scope store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error)
	GetLatestPipelineCanary(ctx context.Context, scope store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error)
	UpdateCanaryDeploymentTraffic(ctx context.Context, scope store.ProjectScope, pipelineID string, trafficPct int) error
	CompleteCanaryDeployment(ctx context.Context, scope store.ProjectScope, pipelineID, status string) error
}

var (
	_ PipelineStore       = (*store.Queries)(nil)
	_ PipelineRunStore    = (*store.Queries)(nil)
	_ PipelineCanaryStore = (*store.Queries)(nil)
)

func (s *Server) pipelineStore() PipelineStore { return s.store }

func (s *Server) pipelineRunStore() PipelineRunStore { return s.store }

func (s *Server) pipelineCanaryStore() PipelineCanaryStore { return s.store }
