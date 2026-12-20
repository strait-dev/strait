package rest

import (
	"context"
	"encoding/json"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

type SDKOutputRequest struct {
	OutputKey string          `json:"output_key" validate:"required"`
	Schema    json.RawMessage `json:"schema,omitempty"`
	Value     json.RawMessage `json:"value" validate:"required"`
}
type SDKOutputInput struct {
	RunID string `path:"run_id"`
	Body  SDKOutputRequest
}
type SDKOutputOutput struct{ Body *domain.RunOutput }

func (s *Server) handleSDKOutput(ctx context.Context, input *SDKOutputInput) (*SDKOutputOutput, error) {
	runID := input.RunID
	req := input.Body
	if err := validatePayloadAgainstSchema(req.Value, req.Schema); err != nil {
		return nil, huma.Error400BadRequest("output schema validation failed: " + err.Error())
	}
	output := &domain.RunOutput{ID: domain.NewIDString(), RunID: runID, OutputKey: req.OutputKey, Schema: req.Schema, Value: req.Value}
	err := s.sdkStore().UpsertRunOutputForActiveRun(ctx, runTokenScope(ctx), output, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to upsert run output", err)
	}
	return &SDKOutputOutput{Body: output}, nil
}
