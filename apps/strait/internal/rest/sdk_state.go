package rest

import (
	"context"
	"encoding/json"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

type SDKSetStateRequest struct {
	Key   string          `json:"key" validate:"required"`
	Value json.RawMessage `json:"value" validate:"required"`
}
type SDKSetStateInput struct {
	RunID string `path:"run_id"`
	Body  SDKSetStateRequest
}
type SDKSetStateOutput struct{ Body *domain.RunState }

const (
	maxRunStateKeyLen   = 256
	maxRunStateValueLen = 64 << 10
)

func (s *Server) handleSDKSetState(ctx context.Context, input *SDKSetStateInput) (*SDKSetStateOutput, error) {
	req := input.Body
	if len(req.Key) > maxRunStateKeyLen {
		return nil, huma.Error400BadRequest("state key must be 256 characters or fewer")
	}
	if len(req.Value) > maxRunStateValueLen {
		return nil, huma.Error400BadRequest("state value must not exceed 64KB")
	}
	state := &domain.RunState{RunID: input.RunID, StateKey: req.Key, Value: req.Value}
	err := s.sdkStore().UpsertRunStateForActiveRun(ctx, runTokenScope(ctx), state, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to upsert run state", err)
	}
	return &SDKSetStateOutput{Body: state}, nil
}

type SDKGetStateInput struct {
	RunID string `path:"run_id"`
	Key   string `path:"state_key"`
}
type SDKGetStateOutput struct{ Body *domain.RunState }

func (s *Server) handleSDKGetState(ctx context.Context, input *SDKGetStateInput) (*SDKGetStateOutput, error) {
	state, err := s.sdkStore().GetRunStateForActiveRun(ctx, runTokenScope(ctx), input.RunID, input.Key, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to get run state", err)
	}
	if state == nil {
		return nil, huma.Error404NotFound("state key not found")
	}
	return &SDKGetStateOutput{Body: state}, nil
}

type SDKListStateOutput struct{ Body Page[domain.RunState] }

func (s *Server) handleSDKListState(ctx context.Context, input *SDKRunIDInput) (*SDKListStateOutput, error) {
	items, err := s.sdkStore().ListRunStateForActiveRun(ctx, runTokenScope(ctx), input.RunID, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to list run state", err)
	}
	return &SDKListStateOutput{Body: wholeList(items)}, nil
}

type SDKDeleteStateInput struct {
	RunID string `path:"run_id"`
	Key   string `path:"state_key"`
}

func (s *Server) handleSDKDeleteState(ctx context.Context, input *SDKDeleteStateInput) (*struct{}, error) {
	err := s.sdkStore().DeleteRunStateForActiveRun(ctx, runTokenScope(ctx), input.RunID, input.Key, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to delete run state", err)
	}
	return noBody[struct{}]()
}

type ListRunStateInput struct {
	RunID string `path:"run_id"`
}
type ListRunStateOutput struct{ Body Page[domain.RunState] }

func (s *Server) handleListRunState(ctx context.Context, input *ListRunStateInput) (*ListRunStateOutput, error) {
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	items, err := s.runDataStore().ListRunStateScoped(ctx, scope, input.RunID)
	if err != nil {
		return nil, internalError("failed to list run state", err)
	}
	return &ListRunStateOutput{Body: wholeList(items)}, nil
}
