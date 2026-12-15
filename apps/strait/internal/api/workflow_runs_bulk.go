package api

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflow"
)

type BulkCancelWorkflowRunsRequest struct {
	WorkflowRunIDs []string `json:"workflow_run_ids" validate:"required,min=1,max=100"`
}
type BulkCancelWorkflowRunsInput struct {
	// The handler validates the request fields in the handler itself, so the
	// generic validator skips the nested struct.
	Body BulkCancelWorkflowRunsRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}
type BulkCancelWorkflowRunsOutput struct{ Body any }

func (s *Server) handleBulkCancelWorkflowRuns(ctx context.Context, input *BulkCancelWorkflowRunsInput) (*BulkCancelWorkflowRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if err := s.checkIDList(req.WorkflowRunIDs); err != nil {
		return nil, err
	}

	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow engine not available")
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}

	ids, err := s.runsInEnvironment(ctx, req.WorkflowRunIDs)
	if err != nil {
		return nil, err
	}

	canceled, err := s.workflowCallback.EndRuns(ctx, scope, ids, domain.WorkflowRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  "canceled by user (bulk)",
		Reason: "parent workflow canceled (bulk)",
	})
	if err != nil {
		return nil, internalError("failed to cancel workflow runs", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunBulkCancelled, "workflow_run", "", map[string]any{
		fieldCount:          len(canceled),
		fieldTotal:          len(req.WorkflowRunIDs),
		fieldWorkflowRunIDs: canceled,
	})

	return &BulkCancelWorkflowRunsOutput{Body: map[string]any{wordCanceled: len(canceled), fieldWorkflowRunIDs: canceled}}, nil
}

// runsInEnvironment keeps the runs an environment-scoped key may act on. A run
// of another environment is left out like a run that does not exist; a check
// that cannot be made fails the whole request.
func (s *Server) runsInEnvironment(ctx context.Context, ids []string) ([]string, error) {
	if environmentIDFromContext(ctx) == "" {
		return ids, nil
	}
	runs, err := s.workflowRunsByIDs(ctx, ids)
	if err != nil {
		return nil, internalError("failed to get workflow run", err)
	}
	actor := accessActor(ctx)
	eligibleIDs := make([]string, 0, len(ids))
	eligibleRuns := make([]*domain.WorkflowRun, 0, len(ids))
	for _, id := range ids {
		run, ok := runs[id]
		if !ok || run == nil || requireProjectMatch(ctx, run.ProjectID) != nil {
			continue
		}
		eligibleIDs = append(eligibleIDs, id)
		eligibleRuns = append(eligibleRuns, run)
	}
	var scope store.ProjectScope
	if projectIDFromContext(ctx) != "" {
		scope, err = requestProjectScope(projectIDFromContext(ctx))
		if err != nil {
			return nil, err
		}
	}
	checks := s.startTargets().CheckWorkflowRuns(ctx, scope, actor, eligibleRuns)
	kept := make([]string, 0, len(ids))
	for i, id := range eligibleIDs {
		checkErr := checks[i]
		if errors.Is(checkErr, access.ErrForbidden) {
			continue
		}
		if checkErr != nil {
			return nil, accessError(checkErr)
		}
		kept = append(kept, id)
	}
	return kept, nil
}

// workflowRunsByIDs reads the workflow runs of the caller's project, or across
// projects for an internal caller, in one query.
func (s *Server) workflowRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.WorkflowRun, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return s.workflowRunStore().GetWorkflowRunsByIDs(ctx, ids)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.workflowRunStore().GetWorkflowRunsByIDsScoped(ctx, scope, ids)
}

type BulkReplayWorkflowRunsRequest struct {
	WorkflowRunIDs []string `json:"workflow_run_ids" validate:"required,min=1,max=100"`
}
type BulkReplayWorkflowRunsInput struct {
	// The handler validates the request fields in the handler itself, so the
	// generic validator skips the nested struct.
	Body BulkReplayWorkflowRunsRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}
type BulkReplayWorkflowRunsOutput struct{ Body any }

//nolint:gocognit,cyclop,gocyclo,maintidx // validation, shared reads and per-run replay stay in one handler.
func (s *Server) handleBulkReplayWorkflowRuns(ctx context.Context, input *BulkReplayWorkflowRunsInput) (*BulkReplayWorkflowRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if s.workflowEngine == nil {
		return nil, huma.Error503ServiceUnavailable("workflow engine not available")
	}
	if err := s.checkIDList(req.WorkflowRunIDs); err != nil {
		return nil, err
	}

	type replayResult struct {
		OriginalRunID string `json:"original_run_id"`
		NewRunID      string `json:"new_run_id,omitempty"`
		Status        string `json:"status"`
		Error         string `json:"error,omitempty"`
	}

	order, runs, err := s.replayOrder(ctx, req.WorkflowRunIDs)
	if err != nil {
		return nil, err
	}
	if err := s.lockReplayRunLimits(ctx, runs); err != nil {
		return nil, internalError("failed to lock workflow run limits", err)
	}

	envErrors := s.replayEnvironmentErrors(ctx, runs)
	batcher, batch := s.prepareReplayBatch(ctx, runs)

	results := make([]replayResult, len(req.WorkflowRunIDs))
	replayed := 0

	for _, i := range order {
		wrID := req.WorkflowRunIDs[i]
		run := runs[i]
		var newRun *domain.WorkflowRun
		failure := s.runItem(ctx, "bulk replay workflow run", func(itemCtx context.Context) error {
			if run == nil {
				return huma.Error404NotFound("workflow run not found")
			}
			if envErr := envErrors[i]; envErr != nil {
				return workflowRunActionError(itemCtx, run, envErr)
			}
			if !run.Status.IsTerminal() {
				return huma.Error400BadRequest("can only retry a workflow run in terminal state")
			}
			var err error
			if batch != nil {
				newRun, err = batcher.RetryWorkflowRunPrepared(itemCtx, batch, run)
			} else {
				newRun, err = s.workflowEngine.RetryWorkflowRun(itemCtx, wrID)
			}
			if err != nil {
				return replayRetryError(err)
			}
			return nil
		}, fieldWorkflowRunID, wrID)
		if failure != nil {
			results[i] = replayResult{OriginalRunID: wrID, Status: wordFailed, Error: failure.message}
			continue
		}
		results[i] = replayResult{OriginalRunID: wrID, NewRunID: newRun.ID, Status: fieldReplayed} //nolint:nilaway // a nil failure means the replay returned a run
		replayed++
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunBulkReplayed, "workflow_run", "", map[string]any{
		fieldCount:          replayed,
		fieldTotal:          len(req.WorkflowRunIDs),
		fieldWorkflowRunIDs: req.WorkflowRunIDs,
	})

	return &BulkReplayWorkflowRunsOutput{Body: map[string]any{fieldResults: results, fieldTotal: len(req.WorkflowRunIDs), fieldReplayed: replayed}}, nil
}

// replayOrder is the order a bulk replay takes its items in, as indexes of ids:
// by workflow. It returns the runs of the ids too, nil for one that names no run:
// its item says so.
func (s *Server) replayOrder(ctx context.Context, ids []string) ([]int, []*domain.WorkflowRun, error) {
	runsByID, err := s.workflowRunsByIDs(ctx, ids)
	if err != nil {
		return nil, nil, internalError("failed to get workflow run", err)
	}
	runs := make([]*domain.WorkflowRun, len(ids))
	workflowIDs := make([]string, len(ids))
	order := make([]int, len(ids))
	scoped := projectIDFromContext(ctx) != ""
	for i, id := range ids {
		order[i] = i
		run := runsByID[id]
		if run == nil || (scoped && requireProjectMatch(ctx, run.ProjectID) != nil) {
			continue
		}
		runs[i], workflowIDs[i] = run, run.WorkflowID
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(workflowIDs[a], workflowIDs[b]) })
	return order, runs, nil
}

// replayEnvironmentErrors checks the runs' environment once, in a batch when
// the access store supports it, before any item runs.
func (s *Server) replayEnvironmentErrors(ctx context.Context, runs []*domain.WorkflowRun) []error {
	envErrors := make([]error, len(runs))
	if environmentIDFromContext(ctx) == "" {
		return envErrors
	}
	indices := make([]int, 0, len(runs))
	checked := make([]*domain.WorkflowRun, 0, len(runs))
	for i, run := range runs {
		if run == nil {
			continue
		}
		indices = append(indices, i)
		checked = append(checked, run)
	}
	if len(checked) == 0 {
		return envErrors
	}
	var scope store.ProjectScope
	if projectID := projectIDFromContext(ctx); projectID != "" {
		scope, _ = requestProjectScope(projectID)
	}
	checks := s.startTargets().CheckWorkflowRuns(ctx, scope, accessActor(ctx), checked)
	for i, idx := range indices {
		envErrors[idx] = checks[i]
	}
	return envErrors
}

// replayRetryBatcher is the optional bulk replay interface of the workflow
// engine: it prepares the shared reads of the runs once and retries each run
// from them. An engine without it runs the single-run retry for each item.
type replayRetryBatcher interface {
	PrepareRetryBatch(ctx context.Context, scope store.ProjectScope, runs []*domain.WorkflowRun) *workflow.RetryBatch
	RetryWorkflowRunPrepared(ctx context.Context, batch *workflow.RetryBatch, original *domain.WorkflowRun) (*domain.WorkflowRun, error)
}

func (s *Server) prepareReplayBatch(ctx context.Context, runs []*domain.WorkflowRun) (replayRetryBatcher, *workflow.RetryBatch) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" || s.workflowEngine == nil {
		return nil, nil
	}
	batcher, ok := s.workflowEngine.(replayRetryBatcher)
	if !ok {
		return nil, nil
	}
	hasRun := false
	for _, run := range runs {
		if run != nil {
			hasRun = true
			break
		}
	}
	if !hasRun {
		return nil, nil
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, nil
	}
	batch := batcher.PrepareRetryBatch(ctx, scope, runs)
	if batch == nil {
		return nil, nil
	}
	return batcher, batch
}

func replayRetryError(err error) error {
	switch {
	case errors.Is(err, domain.ErrWorkflowRunLimit):
		return huma.Error409Conflict("workflow is at max_concurrent_runs")
	case errors.Is(err, domain.ErrWorkflowDisabled):
		return huma.Error409Conflict("workflow is disabled")
	default:
		return internalError("failed to retry workflow run", err)
	}
}
