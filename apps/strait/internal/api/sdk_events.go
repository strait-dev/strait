package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// sdkEventBatchStore writes several events of one run's attempt at once. It is
// required: the batch route has no unfenced fallback.
type sdkEventBatchStore interface {
	InsertEventsForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, events []*domain.RunEvent, attempt int) (int, error)
}

type SDKEventsRequest struct {
	Events []SDKLogRequest `json:"events" validate:"required,min=1,max=500,dive" minItems:"1" maxItems:"500" doc:"Events in the order they happened."`
}
type SDKEventsInput struct {
	RunID string `path:"runID"`
	Body  SDKEventsRequest
}
type SDKEventsResponse struct {
	Accepted int `json:"accepted" doc:"Events written to the run's timeline."`
	Dropped  int `json:"dropped" doc:"Events past the cap of 10,000 events a timeline keeps."`
}
type SDKEventsOutput struct{ Body SDKEventsResponse }

func (s *Server) handleSDKEvents(ctx context.Context, input *SDKEventsInput) (*SDKEventsOutput, error) {
	runID := input.RunID
	batches, ok := s.store.(sdkEventBatchStore)
	if !ok {
		slog.Error("sdk events: the store cannot write event batches", fieldRunID, runID)
		return nil, huma.Error500InternalServerError("failed to insert events")
	}
	events := make([]*domain.RunEvent, len(input.Body.Events))
	for i, req := range input.Body.Events {
		events[i] = sdkLogEvent(runID, req)
	}
	kept, err := batches.InsertEventsForActiveRun(ctx, runTokenScope(ctx), runID, events, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to insert events", fmt.Errorf("%d events of run %s: %w", len(events), runID, err))
	}
	s.publishSDKLogEvents(ctx, runID, events)
	return &SDKEventsOutput{Body: SDKEventsResponse{Accepted: kept, Dropped: len(events) - kept}}, nil
}

// sdkLogEvent turns one logged entry into a timeline event with its defaults.
func sdkLogEvent(runID string, req SDKLogRequest) *domain.RunEvent {
	event := &domain.RunEvent{
		RunID:   runID,
		Type:    domain.EventType(req.Type),
		Level:   req.Level,
		Message: req.Message,
		Data:    req.Data,
	}
	if event.Type == "" {
		event.Type = domain.EventLog
	}
	if event.Level == "" {
		event.Level = wordInfo
	}
	if len(event.Data) == 0 {
		event.Data = json.RawMessage(`{}`)
	}
	return event
}

// publishSDKLogEvents tells the run's live subscribers about logged events, in
// one round trip. Delivery is best effort: the events are already stored.
func (s *Server) publishSDKLogEvents(ctx context.Context, runID string, events []*domain.RunEvent) {
	if s.pubsub == nil {
		return
	}
	now := time.Now().UTC()
	messages := make([]pubsub.PubSubMessage, 0, len(events))
	for _, event := range events {
		payload, err := marshalSDKRunEventPayload(event.Type, runID, event.Level, event.Message, event.Data, now)
		if err != nil {
			slog.Warn("failed to marshal event payload", fieldRunID, runID, fieldError, err)
			continue
		}
		messages = append(messages, pubsub.PubSubMessage{Channel: apiRunPubSubChannel(runID), Data: payload})
	}
	if err := s.pubsub.PublishBatch(ctx, messages); err != nil {
		slog.Warn("failed to publish events", fieldRunID, runID, "events", len(messages), fieldError, err)
	}
}
