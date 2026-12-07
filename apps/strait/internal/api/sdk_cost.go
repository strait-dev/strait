package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"

	"github.com/danielgtaylor/huma/v2"
)

type SDKCostRequest struct {
	CostMicroUSD *int64 `json:"cost_microusd" validate:"required" doc:"What this execution of the run has cost so far, in millionths of a US dollar. A total, not an increment."`
}
type SDKCostInput struct {
	RunID string `path:"runID"`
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
	if err := s.validate.Struct(&input.Body); err != nil {
		return nil, newValidationError(err)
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
	var (
		budgetErr *usage.BudgetError
		capErr    *usage.RunCostCapError
	)
	switch {
	case err == nil:
	case errors.Is(err, usage.ErrBudgetInvalid):
		return nil, huma.Error400BadRequest(err.Error())
	case errors.As(err, &capErr):
		return nil, &typedAPIError{status: http.StatusBadRequest, apiError: APIError{
			Code: usage.CodeRunCostCapExceeded, Message: capErr.Error(),
		}}
	case errors.As(err, &budgetErr):
		body.Stop, body.Reason, body.BudgetIDs = true, budgetErr.Reason, budgetErr.BudgetIDs
	default:
		if errors.Is(err, store.ErrRunConflict) || errors.Is(err, store.ErrRunNotFound) {
			if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
				return nil, sdkErr
			}
		}
		slog.Error("failed to record run cost", "run_id", input.RunID, "error", err)
		return nil, huma.Error500InternalServerError("failed to record run cost")
	}
	if result.State != result.PreviousState {
		s.afterBudgetStop(ctx, input.RunID, result)
	}
	return &SDKCostOutput{Body: body}, nil
}

// afterBudgetStop tells the run's watchers that a budget moved it. A run it ended also
// settles its workflow step and its waiting parent, as a failure reported by the SDK does.
// The move is committed, so a failure here is logged and not returned.
func (s *Server) afterBudgetStop(ctx context.Context, runID string, result usage.CostReportResult) {
	run, err := s.store.GetRun(ctx, runID)
	if err != nil {
		slog.Error("failed to read run stopped by a budget", "run_id", runID, "error", err)
		return
	}
	if run.Status.IsFinal() {
		if s.workflowCallback != nil {
			if err := s.workflowCallback.OnJobRunTerminal(ctx, run); err != nil {
				slog.Error("workflow callback failed", "run_id", runID, "error", err)
			}
		}
		if err := s.tellParent(ctx, run); err != nil {
			slog.Error("failed to report a finished child to its parent", "run_id", runID, "error", err)
		}
	}
	if s.pubsub == nil {
		return
	}
	payload, err := marshalSDKStatusChangePayload(runID, string(result.PreviousState), string(result.State), time.Now().UTC())
	if err != nil {
		slog.Warn("failed to marshal status change payload", "run_id", runID, "error", err)
		return
	}
	if err := s.pubsub.Publish(ctx, apiRunPubSubChannel(runID), payload); err != nil {
		slog.Warn("failed to publish event", "run_id", runID, "error", err)
	}
}
