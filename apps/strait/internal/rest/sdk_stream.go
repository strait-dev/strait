package rest

import (
	"context"
	"log/slog"
	"time"
)

type SDKStreamChunkRequest struct {
	Chunk    string `json:"chunk"`
	StreamID string `json:"stream_id,omitempty"`
	Done     bool   `json:"done,omitempty"`
}
type SDKStreamChunkInput struct {
	RunID string `path:"run_id"`
	Body  SDKStreamChunkRequest
}
type SDKStreamChunkOutput struct{ Body statusAnswer }

func (s *Server) handleSDKStreamChunk(ctx context.Context, input *SDKStreamChunkInput) (*SDKStreamChunkOutput, error) {
	if s.pubsub == nil {
		return &SDKStreamChunkOutput{Body: statusAnswer{Status: "ok"}}, nil
	}
	if err := s.ensureSDKRunActive(ctx, input.RunID); err != nil {
		return nil, err
	}
	streamID := input.Body.StreamID
	if streamID == "" {
		streamID = "default"
	}
	payload, err := marshalSDKStreamChunkPayload(input.Body.Chunk, streamID, input.Body.Done, time.Now().UTC())
	if err != nil {
		return nil, internalError("failed to marshal chunk", err)
	}
	if err := s.pubsub.Publish(ctx, "run_stream:"+input.RunID, payload); err != nil {
		slog.Warn("failed to publish stream chunk", fieldRunID, input.RunID, fieldError, err)
	}
	return &SDKStreamChunkOutput{Body: statusAnswer{Status: "ok"}}, nil
}
