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
)

type BulkCancelPipelineRunsRequest struct {
	PipelineRunIDs []string `json:"pipeline_run_ids" validate:"required,min=1,max=100"`
}
type BulkCancelPipelineRunsInput struct {
	Body BulkCancelPipelineRunsRequest
}
type BulkCancelPipelineRunsOutput struct{ Body any }

func (s *Server) handleBulkCancelPipelineRuns(ctx context.Context, input *BulkCancelPipelineRunsInput) (*BulkCancelPipelineRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if err := s.checkIDList(req.PipelineRunIDs); err != nil {
		return nil, err
	}

	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline engine not available")
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}

	ids, err := s.runsInEnvironment(ctx, req.PipelineRunIDs)
	if err != nil {
		return nil, err
	}

	canceled, err := s.pipelineCallback.EndRuns(ctx, scope, ids, domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  "canceled by user (bulk)",
		Reason: "parent pipeline canceled (bulk)",
	})
	if err != nil {
		return nil, internalError("failed to cancel pipeline runs", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunBulkCancelled, "pipeline_run", "", map[string]any{
		fieldCount:          len(canceled),
		fieldTotal:          len(req.PipelineRunIDs),
		fieldPipelineRunIDs: canceled,
	})

	return &BulkCancelPipelineRunsOutput{Body: map[string]any{wordCanceled: len(canceled), fieldPipelineRunIDs: canceled}}, nil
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
		run, err := s.findPipelineRun(ctx, id)
		if errors.Is(err, store.ErrPipelineRunNotFound) {
			continue
		}
		if err != nil {
			return nil, internalError("failed to get pipeline run", err)
		}
		err = s.startTargets().CheckPipelineRun(ctx, accessActor(ctx), run)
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

type BulkReplayPipelineRunsRequest struct {
	PipelineRunIDs []string `json:"pipeline_run_ids" validate:"required,min=1,max=100"`
}
type BulkReplayPipelineRunsInput struct {
	Body BulkReplayPipelineRunsRequest
}
type BulkReplayPipelineRunsOutput struct{ Body any }

func (s *Server) handleBulkReplayPipelineRuns(ctx context.Context, input *BulkReplayPipelineRunsInput) (*BulkReplayPipelineRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if s.pipelineEngine == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline engine not available")
	}
	if err := s.checkIDList(req.PipelineRunIDs); err != nil {
		return nil, err
	}

	type replayResult struct {
		OriginalRunID string `json:"original_run_id"`
		NewRunID      string `json:"new_run_id,omitempty"`
		Status        string `json:"status"`
		Error         string `json:"error,omitempty"`
	}

	order, runs, err := s.replayOrder(ctx, req.PipelineRunIDs)
	if err != nil {
		return nil, err
	}
	if err := s.lockReplayRunLimits(ctx, runs); err != nil {
		return nil, internalError("failed to lock pipeline run limits", err)
	}

	results := make([]replayResult, len(req.PipelineRunIDs))
	replayed := 0
	runIDsByProject := make(map[string][]string)

	for _, i := range order {
		wrID := req.PipelineRunIDs[i]
		var newRun *domain.PipelineRun
		failure := s.runItem(ctx, "bulk replay pipeline run", func(itemCtx context.Context) error {
			var err error
			_, newRun, err = s.retryPipelineRun(itemCtx, wrID)
			return err
		}, fieldPipelineRunID, wrID)
		if failure != nil {
			results[i] = replayResult{OriginalRunID: wrID, Status: wordFailed, Error: failure.message}
			continue
		}
		results[i] = replayResult{OriginalRunID: wrID, NewRunID: newRun.ID, Status: fieldReplayed} //nolint:nilaway // a nil failure means the replay returned a run
		replayed++
		if newRun.ProjectID != "" {
			runIDsByProject[newRun.ProjectID] = append(runIDsByProject[newRun.ProjectID], wrID)
		}
	}

	s.recordBulkReplayAudit(ctx, domain.AuditActionPipelineRunBulkReplayed, "pipeline_run", fieldPipelineRunIDs, req.PipelineRunIDs, replayed, runIDsByProject)

	return &BulkReplayPipelineRunsOutput{Body: map[string]any{fieldResults: results, fieldTotal: len(req.PipelineRunIDs), fieldReplayed: replayed}}, nil
}

// replayOrder is the order a bulk replay takes its items in, as indexes of ids:
// by pipeline. It returns the runs of the ids too, nil for one that names no run:
// its item says so.
func (s *Server) replayOrder(ctx context.Context, ids []string) ([]int, []*domain.PipelineRun, error) {
	runs := make([]*domain.PipelineRun, len(ids))
	pipelineIDs := make([]string, len(ids))
	order := make([]int, len(ids))
	for i, id := range ids {
		order[i] = i
		run, err := s.tenantPipelineRun(ctx, id)
		if errors.Is(err, store.ErrPipelineRunNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, internalError("failed to get pipeline run", err)
		}
		if run != nil {
			runs[i], pipelineIDs[i] = run, run.PipelineID
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(pipelineIDs[a], pipelineIDs[b]) })
	return order, runs, nil
}
