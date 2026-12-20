package rest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

type SDKCostRequest struct {
	CostMicroUSD *int64 `json:"cost_microusd" validate:"required" doc:"What this execution of the run has cost so far, in millionths of a US dollar. A total, not an increment."`
}
type SDKCostInput struct {
	RunID string `path:"run_id"`
	Body  SDKCostRequest
}

// SDKCostResponse tells a run what it has spent and whether to go on.
type SDKCostResponse struct {
	RunCostMicroUSD int64               `json:"run_cost_microusd" doc:"Everything recorded for the run, over all its executions."`
	Status          domain.RunStateName `json:"status"`
	Stop            bool                `json:"stop" doc:"A per-run budget was passed: the run should stop working."`
	Reason          string              `json:"reason,omitempty"`
	BudgetIDs       []string            `json:"budget_ids,omitempty"`
}
type SDKCostOutput struct{ Body SDKCostResponse }

// handleSDKCost records the cost a running run reports. The run token names the run and
// its attempt, so a run can only report its own cost.
func (s *Server) handleSDKCost(ctx context.Context, input *SDKCostInput) (*SDKCostOutput, error) {
	if s.budgetService == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	result, err := s.budgetService.ReportRunCost(ctx, scope, usage.CostReport{
		RunID: input.RunID, Attempt: runTokenAttemptFromContext(ctx), Claim: runTokenClaimFromContext(ctx),
		TotalMicroUSD: *input.Body.CostMicroUSD,
	})
	body := SDKCostResponse{RunCostMicroUSD: result.RunMicroUSD, Status: result.State}
	if err := s.costReportOutcome(ctx, input.RunID, err, &body); err != nil {
		return nil, err
	}
	if result.State != result.PreviousState {
		s.afterBudgetStop(ctx, input.RunID)
	}
	return &SDKCostOutput{Body: body}, nil
}

// costReportOutcome answers a recorded or refused cost report. A report that
// ran out of budget is answered in the body, not as an error.
func (s *Server) costReportOutcome(ctx context.Context, runID string, err error, body *SDKCostResponse) error {
	var (
		budgetErr *usage.BudgetError
		capErr    *usage.RunCostCapError
	)
	switch {
	case err == nil:
	case errors.Is(err, usage.ErrBudgetInvalid):
		return huma.Error400BadRequest(err.Error())
	case errors.As(err, &capErr):
		return &typedAPIError{status: http.StatusBadRequest, apiError: APIError{
			Code: usage.CodeRunCostCapExceeded, Message: capErr.Error(),
		}}
	case errors.As(err, &budgetErr):
		body.Stop, body.Reason, body.BudgetIDs = true, budgetErr.Reason, budgetErr.BudgetIDs
	default:
		if errors.Is(err, store.ErrRunConflict) || errors.Is(err, store.ErrRunNotFound) {
			if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
				return sdkErr
			}
		}
		return internalError("failed to record run cost", fmt.Errorf("run %s: %w", runID, err))
	}
	return nil
}

// afterBudgetStop settles the pipeline step of a run a budget ended, as a failure reported by
// the SDK does. The move that ended it also queued a waiting parent. The move is committed, so a
// failure here is logged and not returned.
func (s *Server) afterBudgetStop(ctx context.Context, runID string) {
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		slog.Error("failed to read run stopped by a budget", fieldRunID, runID, fieldError, err)
		return
	}
	if run.Status.IsFinal() {
		if s.pipelineCallback != nil {
			if err := s.pipelineCallback.OnJobRunTerminal(ctx, run); err != nil {
				slog.Error("pipeline callback failed", fieldRunID, runID, fieldError, err)
			}
		}
	}
}
