package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/workflows"
)

// RunControls cancels, pauses, resumes and replays runs of every kind.
type RunControls interface {
	Cancel(ctx context.Context, scope store.TenantScope, runID string, by runs.Request) (runs.Outcome, error)
	Pause(ctx context.Context, scope store.TenantScope, runID string, by runs.Request) (runs.Outcome, error)
	Resume(ctx context.Context, scope store.TenantScope, runID string, by runs.Request) (runs.Outcome, error)
	Replay(ctx context.Context, scope store.TenantScope, runID string, req runs.ReplayRequest) (runs.Replay, error)
	CancelAll(ctx context.Context, scope store.TenantScope, runIDs []string, by runs.Request) ([]runs.BulkCancel, error)
	ReplayAll(ctx context.Context, scope store.TenantScope, runIDs []string, req runs.ReplayRequest) ([]runs.BulkReplay, error)
}

var _ RunControls = (*runs.Controls)(nil)

// RunControlsDeps is what the controls of runs need next to the server. Every field is required. All of them are on one
// database handle that routes statements into the transaction of the context (store.NewWithContextRouting).
type RunControlsDeps struct {
	Store    *store.Queries
	Queue    *queue.PgQueQueue
	Engine   *pipelines.PipelineEngine
	Callback *pipelines.StepCallback
}

// SetRunControls serves the controls of runs. It is called before the server serves; without it those routes answer
// 503. A setter, like SetWorkflowStepRoutes, keeps ServerDeps small enough to pass by value.
//
// The limits, the quotas and the checks of a replay are those of a trigger on this server.
func (s *Server) SetRunControls(deps RunControlsDeps) error {
	if deps.Store == nil || deps.Queue == nil || deps.Engine == nil || deps.Callback == nil {
		return errors.New("the controls of runs need a store, the queue, the pipeline engine and the step callback")
	}
	admission := runs.Admission{Store: deps.Store, Queue: deps.Queue, Observe: s.recordTriggerAdmissionGuard}
	jobs, err := runs.NewJobKind(runs.JobKindConfig{
		Store: deps.Store, Canceler: deps.Callback, Replays: deps.Store, Admission: admission, Quotas: s.projectQuota,
		MayRunVersion: s.requireSecretsWriteToRunVersion, DefaultTTL: s.defaultRunTTL(),
	})
	if err != nil {
		return err
	}
	ofPipelines, err := pipelines.NewRunKind(deps.Store, deps.Store, deps.Engine, deps.Callback)
	if err != nil {
		return err
	}
	ofWorkflows, err := workflows.NewRunKind(workflows.RunKindConfig{
		Store: deps.Store, Trees: deps.Store, Dependents: deps.Callback,
		// A control runs in the transaction of its request, which nothing starts again. The queue route of a run is
		// set up as for a trigger, with a bounded wait for a connection, and is not left for a second pass: without
		// one, a server that has not used the route yet would refuse every resume.
		Announce:  store.WorkflowAnnounceFunc(deps.Queue.AnnounceQueuedInTx),
		Admission: admission, Quotas: s.projectQuota,
		Create: store.WorkflowReplayRunCreator(func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
			return deps.Queue.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
				RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
			})
		}),
	})
	if err != nil {
		return err
	}
	controls, err := runs.NewControls(runs.ControlsConfig{
		Store: deps.Store, Jobs: jobs, Pipelines: ofPipelines, Workflows: ofWorkflows, Locks: ofPipelines,
		Quotas: s.projectQuota, ReachesPipelineRun: s.reachesPipelineRun,
	})
	if err != nil {
		return err
	}
	s.runControls = controls
	return nil
}

// projectQuota is the quotas of a project, nil on a server that reads none.
func (s *Server) projectQuota(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
	if s.quotaCache == nil {
		return nil, nil //nolint:nilnil // No quotas limit nothing.
	}
	return s.quotaCache.Get(ctx, projectID)
}

// reachesPipelineRun reports whether the caller may act on a pipeline run.
func (s *Server) reachesPipelineRun(ctx context.Context, _ store.TenantScope, run *domain.PipelineRun) (bool, error) {
	err := s.startTargets().CheckPipelineRun(ctx, accessActor(ctx), run)
	if errors.Is(err, access.ErrForbidden) {
		return false, nil
	}
	return err == nil, err
}

// RunControlAnswer is the run as it is after a cancel, a pause or a resume.
type RunControlAnswer struct {
	Run

	PauseRequested   bool  `json:"pause_requested,omitempty" doc:"The run still runs and is paused when its call ends, after the step in flight is saved."`
	ChildrenCanceled int64 `json:"children_canceled,omitempty" doc:"How many runs below it the cancel ended, as far as they are counted."`
}

// CancelRunRequest is the optional body of a cancel. A body, not a query
// parameter, so the free text stays out of request logs.
type CancelRunRequest struct {
	Reason string `json:"reason,omitempty" maxLength:"500" doc:"Why the run is canceled. Stored as the run's error; \"canceled by user\" when absent."`
}

type CancelRunInput struct {
	RunID string `path:"run_id"`
	// A pointer so the schema marks the body optional.
	Body *CancelRunRequest
}

// RunControlInput names the run to pause or resume.
type RunControlInput struct {
	RunID string `path:"run_id"`
}

// RunControlOutput is the answer of a cancel, a pause or a resume.
type RunControlOutput struct {
	Body *RunControlAnswer
}

func (s *Server) handleCancelRun(ctx context.Context, input *CancelRunInput) (*RunControlOutput, error) {
	var reason string
	if input.Body != nil {
		reason = input.Body.Reason
	}
	return s.controlRun(ctx, input.RunID, runs.OperationCancel, reason)
}

func (s *Server) handlePauseRun(ctx context.Context, input *RunControlInput) (*RunControlOutput, error) {
	return s.controlRun(ctx, input.RunID, runs.OperationPause, "")
}

func (s *Server) handleResumeRun(ctx context.Context, input *RunControlInput) (*RunControlOutput, error) {
	return s.controlRun(ctx, input.RunID, runs.OperationResume, "")
}

// controlRun does one operation on a run of any kind that the caller reaches, and answers with the run after it.
func (s *Server) controlRun(ctx context.Context, runID string, operation runs.Operation, reason string) (*RunControlOutput, error) {
	if s.runControls == nil {
		return nil, errRunControlsMissing
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	by := runs.Request{Reason: reason, CreatedBy: actorFromContext(ctx)}
	var out runs.Outcome
	switch operation {
	case runs.OperationCancel:
		out, err = s.runControls.Cancel(ctx, scope, runID, by)
	case runs.OperationPause:
		out, err = s.runControls.Pause(ctx, scope, runID, by)
	case runs.OperationResume:
		out, err = s.runControls.Resume(ctx, scope, runID, by)
	case runs.OperationReplay:
		err = fmt.Errorf("%q makes a new run", operation)
	}
	if err != nil {
		return nil, s.runControlError(ctx, err, runID, "failed to "+string(operation)+" run")
	}
	if operation == runs.OperationCancel {
		s.recordChildCancellations(ctx, out.Below)
	}
	s.auditRunControl(ctx, operation, out, by)

	answer, err := s.runAgain(ctx, runID)
	if err != nil {
		return nil, err
	}
	return &RunControlOutput{Body: &RunControlAnswer{
		Run: *answer, PauseRequested: out.PauseRequested, ChildrenCanceled: out.Below,
	}}, nil
}

func (s *Server) recordChildCancellations(ctx context.Context, count int64) {
	if count > 0 && s.metrics != nil {
		s.metrics.ChildCancellationsTotal.Add(ctx, count)
	}
}

const (
	fieldChildrenCanceled = "children_canceled"
	resourceRun           = "run"
	resourcePipelineRun   = "pipeline_run"
)

// runAudit is how the Record names the runs of a kind: the resource, the field that holds the id of what ran, and the
// action of each operation. The Record of a workflow run keeps the id of its workflow under job_id.
type runAudit struct {
	resource, targetField string
	actions               map[runs.Operation]string
}

func runAuditOf(kind domain.RunKind) runAudit {
	if kind == domain.RunKindPipeline {
		return runAudit{resource: resourcePipelineRun, targetField: fieldPipelineID, actions: map[runs.Operation]string{
			runs.OperationCancel: domain.AuditActionPipelineRunCancelled,
			runs.OperationPause:  domain.AuditActionPipelineRunPaused,
			runs.OperationResume: domain.AuditActionPipelineRunResumed,
		}}
	}
	return runAudit{resource: resourceRun, targetField: fieldJobID, actions: map[runs.Operation]string{
		runs.OperationCancel: domain.AuditActionRunCancelled,
		runs.OperationPause:  domain.AuditActionRunPaused,
		runs.OperationResume: domain.AuditActionRunResumed,
	}}
}

// auditRunControl records an operation that changed something.
func (s *Server) auditRunControl(ctx context.Context, operation runs.Operation, out runs.Outcome, by runs.Request) {
	if !out.Changed && out.Below == 0 {
		return
	}
	audit := runAuditOf(out.Kind)
	details := map[string]any{
		audit.targetField:   out.TargetID,
		fieldPreviousStatus: string(out.From),
		fieldStatus:         string(out.To),
	}
	if operation == runs.OperationCancel {
		details[fieldChildrenCanceled] = out.Below
		details[fieldReason] = by.CancelReason()
	}
	if out.PauseRequested {
		details["pause_requested"] = true
	}
	s.emitAuditEvent(ctx, audit.actions[operation], audit.resource, out.RunID, details)
}

var (
	errRunControlsMissing = huma.Error503ServiceUnavailable("runs are not controlled here")
	errRunJobOutOfReach   = huma.Error403Forbidden("the run starts a job in another environment; use a project-wide key")
)

// runControlError is the answer to a refused operation on one run. A key of one environment reads a pipeline run that is
// pinned to it, and may not act on it when it starts jobs elsewhere: it is told so, and any other caller that does not
// reach the run is told that there is none.
func (s *Server) runControlError(ctx context.Context, err error, runID, failed string) error {
	if errors.Is(err, store.ErrRunNotFound) && environmentIDFromContext(ctx) != "" {
		if _, readErr := s.ownedRun(ctx, runID); readErr == nil {
			return errRunJobOutOfReach
		}
	}
	return s.runOperationError(ctx, err, failed)
}

// runOperationError is the answer to an operation on a run that the runs module refused.
func (s *Server) runOperationError(ctx context.Context, err error, failed string) error {
	if status, ok := errors.AsType[huma.StatusError](err); ok {
		return status
	}
	if status, ok := errors.AsType[*runs.InvalidStatusError](err); ok {
		return invalidRunStatus(status.Status, string(status.Operation))
	}
	if replayed, ok := errors.AsType[*runs.AlreadyReplayedError](err); ok {
		return &typedAPIError{status: http.StatusConflict, apiError: APIError{
			Code: ErrorCodeConflict, Message: "the run was already replayed", ReplayRunID: replayed.ReplayID,
		}}
	}
	if errors.Is(err, store.ErrProjectNotFound) {
		// The caller named a run, so it is told of the run.
		return huma.Error404NotFound(messageRunNotFound)
	}
	if refused := enqueueAPIError(err); refused != nil {
		return refused
	}
	if errors.Is(err, runs.ErrCostBudget) {
		return s.costBudgetError(ctx)
	}
	if isRetryableDatabaseAdmissionError(err) {
		// What the database did with the request is not known, so it is no refusal that is safe to send again.
		return internalError(failed, err)
	}
	return s.triggerLimitAPIError(err, failed)
}

// costBudgetError refuses a run that the daily cost budget of the project holds, until that day ends.
func (s *Server) costBudgetError(ctx context.Context) error {
	var timezone string
	if quota, err := s.projectQuota(ctx, projectIDFromContext(ctx)); err == nil && quota != nil {
		timezone = quota.Timezone
	}
	return newTriggerLimit429After("project daily cost budget exceeded", secondsToNextDay(time.Now(), timezone))
}

// errNotSupportedForKind refuses an operation that the kind of the run does not have.
var errNotSupportedForKind = &typedAPIError{status: http.StatusUnprocessableEntity, apiError: APIError{
	Code: ErrorCodeNotSupportedForKind, Message: runs.ErrNotSupportedByKind.Error(),
}}

// invalidRunStatus refuses an operation that the status of the run does not allow.
func invalidRunStatus(status domain.RunStateName, operation string) error {
	return &typedAPIError{status: http.StatusConflict, apiError: APIError{
		Code:      ErrorCodeInvalidRunStatus,
		Message:   fmt.Sprintf("cannot %s a %s run", operation, status),
		RunStatus: string(status),
		Operation: operation,
	}}
}
