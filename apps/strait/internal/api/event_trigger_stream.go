package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

var eventTriggerStatusFramePrefix = sseDataFramePrefix(fieldStatus)

func writeEventTriggerStatusFrame(w io.Writer, msg []byte) error {
	return writeSSEDataFrame(w, eventTriggerStatusFramePrefix, msg)
}

func writeEventTriggerKeepaliveFrame(w io.Writer) error {
	return writeSSEKeepaliveFrame(w)
}

// handleEventTriggerStream streams SSE updates for a specific event trigger.
// Subscribes to the trigger-specific channel ("event_trigger:{id}") which receives
// direct publishes from send/cancel handlers for sub-millisecond delivery.
// The outbox relay also publishes every trigger change on the project's feed;
// the trigger-specific channel is the targeted, low-latency one.
func (s *Server) handleEventTriggerStream(w http.ResponseWriter, r *http.Request) {
	eventKey, projectID, ok := eventTriggerStreamRequest(w, r)
	if !ok {
		return
	}

	trigger, ok := s.readableEventTrigger(w, r, eventKey, projectID)
	if !ok {
		return
	}
	s.emitInternalSecretBypassAuditIfProjectless(r.Context(), trigger.ProjectID, "event_trigger_stream.project_match", "handleEventTriggerStream", "event_trigger", trigger.ID)

	// If already terminal, return the final state as a single SSE message.
	if trigger.Status != domain.EventTriggerStatusWaiting {
		s.writeTerminalTriggerSSE(w, trigger)
		return
	}

	if !s.acquireSSEConn(trigger.ProjectID) {
		respondError(w, r, http.StatusServiceUnavailable, "too many SSE connections")
		return
	}
	defer s.releaseSSEConn(trigger.ProjectID)

	if _, ok := w.(http.Flusher); !ok {
		respondError(w, r, http.StatusInternalServerError, "streaming not supported")
		return
	}

	if s.pubsub == nil {
		respondError(w, r, http.StatusServiceUnavailable, "streaming not available")
		return
	}

	// Apply max connection duration timeout.
	ctx, cancel := context.WithTimeout(r.Context(), s.sseMaxDuration())
	defer cancel()

	// Subscribe to the trigger-specific channel (same pattern as run:{runID}).
	channel := eventTriggerChannel(trigger.ID)
	sub, err := s.pubsub.Subscribe(ctx, channel)
	if err != nil {
		respondServerError(w, r, "failed to subscribe", err)
		return
	}
	defer sub.Close()

	trigger, ok = s.readableEventTrigger(w, r, eventKey, projectID)
	if !ok {
		return
	}
	if trigger.Status != domain.EventTriggerStatusWaiting {
		s.writeTerminalTriggerSSE(w, trigger)
		return
	}

	s.streamEventTrigger(ctx, w, sub, trigger)
}

// streamEventTrigger opens the response on a waiting trigger: its state first,
// then its updates.
func (s *Server) streamEventTrigger(ctx context.Context, w http.ResponseWriter, sub *pubsub.Subscription, trigger *domain.EventTrigger) {
	response := s.startSSE(w)
	defer response.finish()
	if err := response.send(nil); err != nil {
		return
	}

	if err := sendTriggerState(response, trigger); err != nil {
		return
	}

	ticker := time.NewTicker(s.sseKeepalive())
	defer ticker.Stop()

	s.forwardEventTrigger(ctx, sub, ticker.C, response, trigger)
}

// eventTriggerStreamRequest reads which trigger of which project the request
// asks for. It answers the request itself when it names none.
func eventTriggerStreamRequest(w http.ResponseWriter, r *http.Request) (eventKey, projectID string, ok bool) {
	eventKey = chi.URLParam(r, "eventKey")
	if errMsg := validateEventKey(eventKey); errMsg != "" {
		respondError(w, r, http.StatusBadRequest, errMsg)
		return "", "", false
	}

	projectID = projectIDFromContext(r.Context())
	if projectID == "" && !isInternalCaller(r.Context()) {
		respondError(w, r, http.StatusBadRequest, "project context is required -- authenticate with an API key")
		return "", "", false
	}
	return eventKey, projectID, true
}

// sendTriggerState sends the state the stream starts from. A trigger that
// cannot be encoded is left out.
func sendTriggerState(response sseResponse, trigger *domain.EventTrigger) error {
	data, err := json.Marshal(redactedEventTrigger(trigger))
	if err != nil {
		return nil //nolint:nilerr // the stream still carries the updates
	}
	return response.send(func(w io.Writer) error { return writeEventTriggerStatusFrame(w, data) })
}

// readableEventTrigger loads the trigger the caller may see under eventKey. It
// answers the request itself when there is none.
func (s *Server) readableEventTrigger(w http.ResponseWriter, r *http.Request, eventKey, projectID string) (*domain.EventTrigger, bool) {
	trigger, err := s.resolveEventTriggerByKey(r.Context(), eventKey, projectID, r.URL.Query().Get("trigger_id"))
	if err != nil {
		respondServerError(w, r, "failed to get event trigger", err)
		return nil, false
	}
	if trigger == nil {
		respondError(w, r, http.StatusNotFound, "event trigger not found")
		return nil, false
	}
	if err := requireProjectMatch(r.Context(), trigger.ProjectID); err != nil {
		respondError(w, r, http.StatusNotFound, "event trigger not found")
		return nil, false
	}

	if err := requireEnvironmentMatch(r.Context(), trigger.EnvironmentID); err != nil {
		respondError(w, r, http.StatusNotFound, "event trigger not found")
		return nil, false
	}
	return trigger, true
}

// forwardEventTrigger sends the trigger's updates until it is terminal or the
// client, the server or the subscription ends the stream.
func (s *Server) forwardEventTrigger(ctx context.Context, sub *pubsub.Subscription, keepalive <-chan time.Time, response sseResponse, trigger *domain.EventTrigger) {
	var gapEnd <-chan time.Time
	key := s.streamKeyOf(ctx)
	defer key.stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.streamsDone:
			return
		case <-key.due():
			if !key.works(ctx) {
				return
			}
		case <-sub.Reconnected():
			gapEnd = sseGapDelay()
		case <-gapEnd:
			// The terminal update may be among the lost ones; a reconnecting
			// client gets the current state.
			return
		case msg, ok := <-sub.Ch:
			if !ok || !forwardTriggerUpdate(ctx, response, trigger, msg) {
				return
			}
		case <-keepalive:
			if err := response.send(writeEventTriggerKeepaliveFrame); err != nil {
				return
			}
		}
	}
}

// forwardTriggerUpdate sends one update and reports whether the stream goes on.
func forwardTriggerUpdate(ctx context.Context, response sseResponse, trigger *domain.EventTrigger, msg []byte) bool {
	envelope, ok := eventTriggerStreamEnvelopeAllowed(ctx, trigger, msg)
	if !ok {
		return true
	}
	if err := response.send(func(w io.Writer) error { return writeEventTriggerStatusFrame(w, stripSSENewlines(msg)) }); err != nil {
		return false
	}
	return !eventTriggerStreamStatusCloses(envelope.Status)
}

// writeTerminalTriggerSSE sends a single SSE message for a terminal trigger and closes.
func (s *Server) writeTerminalTriggerSSE(w http.ResponseWriter, trigger *domain.EventTrigger) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		respondError(w, nil, http.StatusInternalServerError, "streaming not supported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if data, err := json.Marshal(redactedEventTrigger(trigger)); err == nil {
		_ = writeEventTriggerStatusFrame(w, data)
	}
	flusher.Flush()
}

type eventTriggerStreamEnvelope struct {
	ID            string `json:"id"`
	ProjectID     string `json:"project_id"`
	EnvironmentID string `json:"environment_id"`
	Status        string `json:"status"`
}

func eventTriggerStreamEnvelopeAllowed(ctx context.Context, trigger *domain.EventTrigger, msg []byte) (eventTriggerStreamEnvelope, bool) {
	var envelope eventTriggerStreamEnvelope
	if err := json.Unmarshal(msg, &envelope); err != nil {
		return envelope, false
	}
	if envelope.ID != trigger.ID {
		return envelope, false
	}
	if envelope.ProjectID == "" || envelope.ProjectID != trigger.ProjectID {
		return envelope, false
	}
	if envelope.EnvironmentID != trigger.EnvironmentID {
		return envelope, false
	}
	callerEnv := environmentIDFromContext(ctx)
	if callerEnv != "" {
		if envelope.EnvironmentID == "" || envelope.EnvironmentID != callerEnv {
			return envelope, false
		}
		return envelope, true
	}
	return envelope, true
}

func eventTriggerStreamStatusCloses(status string) bool {
	return status != "" && status != domain.EventTriggerStatusWaiting
}

// publishTriggerStatusChange publishes a status change to the trigger-specific
// Redis pubsub channel for real-time SSE delivery. Non-fatal on error.
func (s *Server) publishTriggerStatusChange(ctx context.Context, trigger *domain.EventTrigger) {
	PublishTriggerStatusChange(ctx, s.pubsub, trigger)
}

// PublishTriggerStatusChange tells the streams of a wait what became of it. The process that fires
// timers calls it for the waits an event or a timeout ended.
func PublishTriggerStatusChange(ctx context.Context, publisher pubsub.Publisher, trigger *domain.EventTrigger) {
	if publisher == nil {
		return
	}

	payload, err := marshalTriggerStatusChangePayload(trigger, time.Now().UTC())
	if err != nil {
		slog.Warn("failed to marshal trigger status payload", "trigger_id", trigger.ID, fieldError, err)
		return
	}

	channel := eventTriggerChannel(trigger.ID)
	if err := publisher.Publish(ctx, channel, payload); err != nil {
		slog.Warn("failed to publish trigger status change", "trigger_id", trigger.ID, "channel", channel, fieldError, err)
	}
}

func eventTriggerChannel(triggerID string) string {
	return "event_trigger:" + triggerID
}

type triggerStatusChangePayload struct {
	ID            string     `json:"id"`
	EventKey      string     `json:"event_key"`
	Status        string     `json:"status"`
	ProjectID     string     `json:"project_id"`
	EnvironmentID string     `json:"environment_id"`
	SourceType    string     `json:"source_type"`
	ReceivedAt    *time.Time `json:"received_at"`
	Error         string     `json:"error"`
	Timestamp     time.Time  `json:"timestamp"`
}

func marshalTriggerStatusChangePayload(trigger *domain.EventTrigger, timestamp time.Time) ([]byte, error) {
	return json.Marshal(triggerStatusChangePayload{
		ID:            trigger.ID,
		EventKey:      trigger.EventKey,
		Status:        trigger.Status,
		ProjectID:     trigger.ProjectID,
		EnvironmentID: trigger.EnvironmentID,
		SourceType:    trigger.SourceType,
		ReceivedAt:    trigger.ReceivedAt,
		Error:         trigger.Error,
		Timestamp:     timestamp,
	})
}
