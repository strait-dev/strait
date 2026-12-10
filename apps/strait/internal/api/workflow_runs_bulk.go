package api

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

type BulkCancelWorkflowRunsRequest struct {
	WorkflowRunIDs []string `json:"workflow_run_ids" validate:"required,min=1,max=100"`
}
type BulkCancelWorkflowRunsInput struct {
	Body BulkCancelWorkflowRunsRequest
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

	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}

	ids, err := s.runsInEnvironment(ctx, req.WorkflowRunIDs)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	canceled, err := s.store.BulkCancelWorkflowRunsScoped(ctx, scope, ids, now)
	if err != nil {
		return nil, internalError("failed to cancel workflow runs", err)
	}

	// Cancel associated step runs and job runs for each canceled workflow run.
	for _, wrID := range canceled {
		if _, err := s.store.CancelNonTerminalStepRunsScoped(ctx, scope, wrID, now, "parent workflow canceled (bulk)"); err != nil {
			slog.Error("failed to cancel step runs", "workflow_run_id", wrID, "error", err)
		}
		if _, err := s.store.CancelJobRunsByWorkflowRunScoped(ctx, scope, wrID, now, "parent workflow canceled (bulk)"); err != nil {
			slog.Error("failed to cancel job runs", "workflow_run_id", wrID, "error", err)
		}
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunBulkCancelled, "workflow_run", "", map[string]any{
		"count":            len(canceled),
		"total":            len(req.WorkflowRunIDs),
		"workflow_run_ids": canceled,
	})

	return &BulkCancelWorkflowRunsOutput{Body: map[string]any{"canceled": len(canceled), "workflow_run_ids": canceled}}, nil
}

// runsInEnvironment keeps the runs an environment-scoped key may act on. A run
// of another environment is left out like a run that does not exist; a check
// that cannot be made fails the whole request.
func (s *Server) runsInEnvironment(ctx context.Context, ids []string) ([]string, error) {
	if environmentIDFromContext(ctx) == "" {
		return ids, nil
	}
	kept := make([]string, 0, len(ids))
	for _, id := range ids {
		run, err := s.tenantWorkflowRun(ctx, id)
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			continue
		}
		if err != nil {
			return nil, internalError("failed to get workflow run", err)
		}
		if requireProjectMatch(ctx, run.ProjectID) != nil {
			continue
		}
		err = s.startTargets().CheckRunEnvironment(ctx, accessActor(ctx), run.WorkflowID, run.WorkflowVersion)
		if errors.Is(err, access.ErrForbidden) {
			continue
		}
		if err != nil {
			return nil, accessError(err)
		}
		kept = append(kept, id)
	}
	return kept, nil
}

type BulkReplayWorkflowRunsRequest struct {
	WorkflowRunIDs []string `json:"workflow_run_ids" validate:"required,min=1,max=100"`
}
type BulkReplayWorkflowRunsInput struct {
	Body BulkReplayWorkflowRunsRequest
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
		}, "workflow_run_id", wrID)
		if failure != nil {
			results[i] = replayResult{OriginalRunID: wrID, Status: "failed", Error: failure.message}
			continue
		}
		results[i] = replayResult{OriginalRunID: wrID, NewRunID: newRun.ID, Status: "replayed"}
		replayed++
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunBulkReplayed, "workflow_run", "", map[string]any{
		"count":            replayed,
		"total":            len(req.WorkflowRunIDs),
		"workflow_run_ids": req.WorkflowRunIDs,
	})

	return &BulkReplayWorkflowRunsOutput{Body: map[string]any{"results": results, "total": len(req.WorkflowRunIDs), "replayed": replayed}}, nil
}

// replayOrder is the order a bulk replay takes its items in, as indexes of ids:
// by workflow. It returns the runs of the ids too, nil for one that names no run:
// its item says so.
func (s *Server) replayOrder(ctx context.Context, ids []string) ([]int, []*domain.WorkflowRun, error) {
	runs := make([]*domain.WorkflowRun, len(ids))
	workflowIDs := make([]string, len(ids))
	order := make([]int, len(ids))
	for i, id := range ids {
		order[i] = i
		run, err := s.tenantWorkflowRun(ctx, id)
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, internalError("failed to get workflow run", err)
		}
		if run != nil {
			runs[i], workflowIDs[i] = run, run.WorkflowID
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(workflowIDs[a], workflowIDs[b]) })
	return order, runs, nil
}
