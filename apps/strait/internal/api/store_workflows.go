package api

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the workflows area: definitions, workflow runs and canaries.

// WorkflowStore is what the handlers of workflow definitions, versions and policies
// need.
type WorkflowStore interface {
	CreateWorkflow(ctx context.Context, w *domain.Workflow) error
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	GetWorkflowScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Workflow, error)
	GetWorkflowBySlug(ctx context.Context, projectID, slug string) (*domain.Workflow, error)
	ListWorkflowsScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Workflow, error)
	ListWorkflowsByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Workflow, error)
	UpdateWorkflow(ctx context.Context, w *domain.Workflow) error
	DeleteWorkflow(ctx context.Context, id string) error
	CreateWorkflowVersionSnapshot(ctx context.Context, workflowID string, version int) error
	CreateWorkflowStep(ctx context.Context, step *domain.WorkflowStep) error
	ListStepsByWorkflowScoped(ctx context.Context, scope store.ProjectScope, workflowID string) ([]domain.WorkflowStep, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
	DeleteStepsByWorkflow(ctx context.Context, workflowID string) error
	ListWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, workflowID string, limit int) ([]domain.WorkflowVersion, error)
	GetWorkflowVersionByVersionIDScoped(ctx context.Context, scope store.ProjectScope, workflowID, versionID string) (*domain.WorkflowVersion, error)
	ListActiveWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, workflowID string) ([]store.ActiveVersion, error)
	UpsertWorkflowPolicy(ctx context.Context, p *domain.WorkflowPolicy) error
	GetWorkflowPolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.WorkflowPolicy, error)
	CountActiveWorkflowRunsByVersion(ctx context.Context, workflowID, versionID string) (int, error)
	CountRunningWorkflowRuns(ctx context.Context, workflowID string) (int, error)
}

// WorkflowRunStore is what the workflow run handlers need: runs, step runs,
// approvals and the events that used up their retries.
type WorkflowRunStore interface {
	GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error)
	GetWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowRun, error)
	GetWorkflowRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.WorkflowRun, error)
	GetWorkflowRunsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.WorkflowRun, error)
	ListWorkflowRunsScoped(ctx context.Context, scope store.TenantScope, workflowID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error)
	ListWorkflowRunsByProjectScoped(ctx context.Context, scope store.TenantScope, status *domain.WorkflowRunStatus, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error)
	ListWorkflowRunsByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error)
	ListStepRunsByWorkflowRunScoped(ctx context.Context, scope store.TenantScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error)
	CreateWorkflowRunLabels(ctx context.Context, workflowRunID string, labels map[string]string) error
	ListWorkflowRunLabels(ctx context.Context, workflowRunID string) (map[string]string, error)
	UpdateWorkflowRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error
	UpdateStepRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error
	GetStepRunByWorkflowRunAndRefScoped(ctx context.Context, scope store.ProjectScope, workflowRunID, stepRef string) (*domain.WorkflowStepRun, error)
	ListWorkflowStepDecisions(
		ctx context.Context,
		workflowRunID, stepRef, decisionType string,
		limit int,
		cursor *domain.PageCursor,
	) ([]domain.WorkflowStepDecision, error)
	GetWorkflowStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.WorkflowStepApproval, error)
	UpdateWorkflowStepApproval(ctx context.Context, id string, status string, approvedBy string, approvedAt *time.Time, errMsg string) error
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope store.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelJobRunsByWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	LockWorkflowRunLimits(ctx context.Context, scope store.ProjectScope, workflowIDs []string) error
	MarkJobRunsPausedByWorkflowRun(ctx context.Context, workflowRunID string) (int64, error)
	RequeuePausedJobRuns(ctx context.Context, workflowRunID string) (int64, error)
	ListWorkflowDeadLetters(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.WorkflowDeadLetter, error)
	ReplayWorkflowDeadLetter(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowDeadLetter, error)
}

// WorkflowCanaryStore is what the workflow canary handlers need.
type WorkflowCanaryStore interface {
	CreateCanaryDeployment(ctx context.Context, canary *domain.CanaryDeployment) error
	GetActiveCanaryDeployment(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
	GetLatestWorkflowCanary(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
	UpdateCanaryDeploymentTraffic(ctx context.Context, scope store.ProjectScope, workflowID string, trafficPct int) error
	CompleteCanaryDeployment(ctx context.Context, scope store.ProjectScope, workflowID, status string) error
}

var (
	_ WorkflowStore       = (*store.Queries)(nil)
	_ WorkflowRunStore    = (*store.Queries)(nil)
	_ WorkflowCanaryStore = (*store.Queries)(nil)
)

func (s *Server) workflowStore() WorkflowStore { return s.store }

func (s *Server) workflowRunStore() WorkflowRunStore { return s.store }

func (s *Server) workflowCanaryStore() WorkflowCanaryStore { return s.store }
