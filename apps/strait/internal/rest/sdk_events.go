package rest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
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

// SDKRunEvent is one event of a run: a line of its log, or an annotation of the run.
type SDKRunEvent struct {
	Type        string            `json:"type,omitempty" doc:"log when left out, and annotation for an event with annotations"`
	Level       string            `json:"level,omitempty" doc:"info when left out"`
	Message     string            `json:"message,omitempty" validate:"required_without=Annotations" doc:"Needed unless the event has annotations"`
	Data        json.RawMessage   `json:"data,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty" doc:"Text by key, at most 50 with keys of 128 and values of 1,024 characters. It joins the metadata of the run, by which runs are filtered, and the timeline keeps it as an event of the type annotation."`
}

type SDKEventsRequest struct {
	Events []SDKRunEvent `json:"events" validate:"required,min=1,max=500,dive" minItems:"1" maxItems:"500" doc:"Events in the order they happened."`
}
type SDKEventsInput struct {
	RunID string `path:"run_id"`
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
	annotations := map[string]string{}
	for i, req := range input.Body.Events {
		event, err := sdkRunEvent(runID, req)
		if err != nil {
			return nil, huma.Error400BadRequest(fmt.Sprintf("events[%d]: %s", i, err))
		}
		events[i] = event
		maps.Copy(annotations, req.Annotations)
	}
	if len(annotations) > maxRunAnnotations {
		return nil, huma.Error400BadRequest(errTooManyAnnotations.Error())
	}
	// The metadata goes first: joining it twice changes nothing, so a call that is sent again after a failure
	// in between does not repeat its events.
	if len(annotations) > 0 {
		if err := s.sdkStore().UpdateRunMetadataForActiveRun(ctx, runTokenScope(ctx), runID, annotations, runTokenAttemptFromContext(ctx)); err != nil {
			if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
				return nil, sdkErr
			}
			return nil, internalError("failed to annotate run", fmt.Errorf("run %s: %w", runID, err))
		}
	}
	kept, err := batches.InsertEventsForActiveRun(ctx, runTokenScope(ctx), runID, events, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to insert events", fmt.Errorf("%d events of run %s: %w", len(events), runID, err))
	}
	s.publishSDKEvents(ctx, runID, events)
	return &SDKEventsOutput{Body: SDKEventsResponse{Accepted: kept, Dropped: len(events) - kept}}, nil
}

// What one request may annotate a run with.
const (
	maxRunAnnotations     = 50
	maxAnnotationKeyLen   = 128
	maxAnnotationValueLen = 1024
)

var errTooManyAnnotations = fmt.Errorf("too many annotations (max %d)", maxRunAnnotations)

func checkAnnotations(annotations map[string]string) error {
	if len(annotations) > maxRunAnnotations {
		return errTooManyAnnotations
	}
	for key, value := range annotations {
		switch {
		case strings.TrimSpace(key) == "":
			return errors.New("annotation keys must be non-empty")
		case len(key) > maxAnnotationKeyLen:
			return fmt.Errorf("annotation key too long (max %d characters)", maxAnnotationKeyLen)
		case len(value) > maxAnnotationValueLen:
			return fmt.Errorf("annotation value too long (max %d characters)", maxAnnotationValueLen)
		}
	}
	return nil
}

// sdkRunEvent turns one event that a run sent into a timeline event with its defaults.
func sdkRunEvent(runID string, req SDKRunEvent) (*domain.RunEvent, error) {
	event := &domain.RunEvent{
		RunID:   runID,
		Type:    cmp.Or(domain.EventType(req.Type), domain.EventLog),
		Level:   cmp.Or(req.Level, wordInfo),
		Message: req.Message,
		Data:    req.Data,
	}
	switch {
	case len(req.Annotations) > 0:
		return event, annotationEvent(event, req)
	case event.Type == domain.EventAnnotation:
		return nil, errors.New("an annotation needs annotations")
	case len(event.Data) == 0:
		event.Data = json.RawMessage(`{}`)
	}
	return event, nil
}

// annotationEvent makes event an annotation, whose data is what it annotates the run with.
func annotationEvent(event *domain.RunEvent, req SDKRunEvent) error {
	if req.Type != "" && event.Type != domain.EventAnnotation {
		return errors.New("annotations belong to an event of the type annotation")
	}
	if len(req.Data) > 0 {
		return errors.New("an event has data or annotations, not both")
	}
	if err := checkAnnotations(req.Annotations); err != nil {
		return err
	}
	data, err := json.Marshal(req.Annotations)
	if err != nil {
		return fmt.Errorf("encode annotations: %w", err)
	}
	event.Type, event.Data = domain.EventAnnotation, data
	return nil
}

// publishSDKEvents tells the run's live subscribers about logged events, in
// one round trip. Delivery is best effort: the events are already stored.
func (s *Server) publishSDKEvents(ctx context.Context, runID string, events []*domain.RunEvent) {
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
