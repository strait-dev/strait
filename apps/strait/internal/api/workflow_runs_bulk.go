package api

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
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
	type environmentCheckKey struct {
		workflowID     string
		version        int
		runEnvironment string
	}
	checks := make(map[environmentCheckKey]error, len(runs))
	kept := make([]string, 0, len(ids))
	for _, id := range ids {
		run, ok := runs[id]
		if !ok || run == nil || requireProjectMatch(ctx, run.ProjectID) != nil {
			continue
		}
		key := environmentCheckKey{workflowID: run.WorkflowID, version: run.WorkflowVersion, runEnvironment: run.EnvironmentID}
		checkErr, seen := checks[key]
		if !seen {
			checkErr = s.startTargets().CheckWorkflowRun(ctx, actor, run)
			checks[key] = checkErr
		}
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

	results := make([]replayResult, len(req.WorkflowRunIDs))
	replayed := 0

	for _, i := range order {
		wrID := req.WorkflowRunIDs[i]
		var newRun *domain.WorkflowRun
		failure := s.runItem(ctx, "bulk replay workflow run", func(itemCtx context.Context) error {
			var err error
			_, newRun, err = s.retryWorkflowRun(itemCtx, wrID)
			return err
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
