package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/workflow"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const maxEventTriggerPurgeDays = 36500

// SendEventRequest is the payload for POST /v1/events/{eventKey}/send.
type SendEventRequest struct {
	Payload json.RawMessage `json:"payload,omitempty"`
}

func validateEventKey(key string) string {
	if len(key) == 0 {
		return "event key is required"
	}
	if len(key) > 512 {
		return "event key must be at most 512 characters"
	}
	for i := range len(key) {
		if key[i] < 0x20 {
			return "event key contains invalid characters (control characters not allowed)"
		}
	}
	return ""
}

type eventTriggerMutation string

const (
	eventTriggerMutationSend   eventTriggerMutation = "send"
	eventTriggerMutationCancel eventTriggerMutation = "cancel"
)

func eventTriggerMutationScope(trigger *domain.EventTrigger, mutation eventTriggerMutation) string {
	if trigger.SourceType == domain.EventSourceWorkflowStep {
		if mutation == eventTriggerMutationCancel {
			return domain.ScopeWorkflowsWrite
		}
		return domain.ScopeWorkflowsTrigger
	}
	if mutation == eventTriggerMutationCancel {
		return domain.ScopeJobsWrite
	}
	return domain.ScopeJobsTrigger
}

func (s *Server) requireEventTriggerMutationPermission(ctx context.Context, trigger *domain.EventTrigger, mutation eventTriggerMutation) error {
	required := eventTriggerMutationScope(trigger, mutation)
	if s.hasProjectPermission(ctx, required) {
		return nil
	}
	return huma.Error403Forbidden("insufficient permissions: requires " + required)
}

type SendEventInput struct {
	EventKey string `path:"eventKey"`
	Body     SendEventRequest
}
type SendEventOutput struct {
	Body *domain.EventTrigger
}

// resolveEventTriggerByKey resolves an event trigger from a user-supplied event
// key, scoping the lookup to the caller's project whenever a project context is
// present. Event keys are unique per project (migration 000284 replaced the
// global UNIQUE(event_key) with UNIQUE(project_id, event_key)), so an unscoped
// lookup can non-deterministically resolve another tenant's row when two
// projects share a key. The unscoped lookup is reserved for the explicit
// projectless internal-caller path (internal management secret).
func (s *Server) resolveEventTriggerByKey(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
	if projectID != "" {
		return s.store.GetEventTriggerByEventKeyForProject(ctx, eventKey, projectID)
	}
	return s.store.GetEventTriggerByEventKey(ctx, eventKey)
}

func (s *Server) handleSendEvent(ctx context.Context, input *SendEventInput) (*SendEventOutput, error) {
	eventKey := input.EventKey
	if errMsg := validateEventKey(eventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	req := input.Body
	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	trigger, err := s.resolveEventTriggerByKey(ctx, eventKey, projectID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get event trigger")
	}
	if trigger == nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if err := requireProjectMatch(ctx, trigger.ProjectID); err != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAuditForProject(ctx, trigger.ProjectID, "send_event.project_match", "handleSendEvent", "event_trigger", trigger.ID)
	}
	if err := requireEnvironmentMatch(ctx, trigger.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if err := s.requireEventTriggerMutationPermission(ctx, trigger, eventTriggerMutationSend); err != nil {
		return nil, err
	}
	if trigger.Status != domain.EventTriggerStatusWaiting {
		if trigger.Status == domain.EventTriggerStatusReceived && payloadsMatch(trigger.ResponsePayload, req.Payload) {
			return &SendEventOutput{Body: trigger}, nil
		}
		return nil, huma.Error409Conflict("event trigger is not in waiting state")
	}
	if match, err := eventfilter.Eval(trigger.FilterExpr, req.Payload); err != nil || !match {
		return nil, huma.Error422UnprocessableEntity("payload does not match the wait's filter_expr")
	}

	if err := s.deliverEventToWait(ctx, trigger, req.Payload, eventKey); err != nil {
		return nil, err
	}
	return &SendEventOutput{Body: trigger}, nil
}

// deliverEventToWait hands the payload to a waiting event trigger and records the
// delivery.
func (s *Server) deliverEventToWait(ctx context.Context, trigger *domain.EventTrigger, payload json.RawMessage, eventKey string) error {
	now := time.Now()
	if err := s.receiveEventTrigger(ctx, trigger, payload, now, eventKey); err != nil {
		return err
	}

	sentBy := senderIdentity(ctx)
	scope, err := requestScopeIn(ctx, trigger.ProjectID)
	if err != nil {
		return err
	}
	if err := s.store.SetEventTriggerSentBy(ctx, scope, trigger.ID, sentBy); err != nil {
		slog.Warn("failed to set sent_by", "trigger_id", trigger.ID, "error", err)
	}
	trigger.SentBy = sentBy
	s.publishTriggerStatusChange(ctx, trigger)
	if s.metrics != nil {
		attrs := metric.WithAttributes(attribute.String("source_type", trigger.SourceType))
		s.metrics.EventTriggersReceived.Add(ctx, 1, attrs)
		s.metrics.EventTriggerWaitDuration.Record(ctx, now.Sub(trigger.RequestedAt).Seconds(), attrs)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSent, "event_trigger", trigger.ID, map[string]any{
		"event_key":    eventKey,
		"source_type":  trigger.SourceType,
		"payload_size": len(payload),
	})
	return nil
}

func (s *Server) receiveEventTrigger(
	ctx context.Context,
	trigger *domain.EventTrigger,
	payload json.RawMessage,
	now time.Time,
	eventKey string,
) error {
	switch {
	case trigger.SourceType == domain.EventSourceJobRun && trigger.JobRunID != "":
		return s.receiveJobRunEventTrigger(ctx, trigger, payload, now)
	case trigger.SourceType == domain.EventSourceWorkflowStep && trigger.WorkflowStepRunID != "":
		return s.receiveWorkflowStepEventTrigger(ctx, trigger, payload, now, eventKey)
	default:
		return s.receiveStandaloneEventTrigger(ctx, trigger, payload, now, eventKey)
	}
}

func (s *Server) receiveJobRunEventTrigger(
	ctx context.Context,
	trigger *domain.EventTrigger,
	payload json.RawMessage,
	now time.Time,
) error {
	scope, err := requestScopeIn(ctx, trigger.ProjectID)
	if err != nil {
		return err
	}
	if err := s.store.ReceiveEventAndRequeueRun(ctx, scope, trigger.ID, payload, now, trigger.JobRunID); err != nil {
		return receiveEventAPIError(err, "failed to receive event")
	}
	if err := s.enqueueExistingReadyRun(ctx, trigger.JobRunID); err != nil {
		return receiveEventAPIError(err, "failed to enqueue resumed run")
	}
	markEventTriggerReceived(trigger, payload, now)
	return nil
}

type existingRunEnqueuer interface {
	EnqueueExisting(context.Context, *domain.JobRun) error
}

func (s *Server) enqueueExistingRunIfSupported(ctx context.Context, run *domain.JobRun) error {
	if run == nil || run.Status != domain.RunStateQueued {
		return nil
	}
	enqueuer, ok := s.queue.(existingRunEnqueuer)
	if !ok {
		return nil
	}
	return enqueuer.EnqueueExisting(ctx, run)
}

func (s *Server) enqueueExistingReadyRun(ctx context.Context, runID string) error {
	if runID == "" || s.queue == nil {
		return nil
	}
	_, ok := s.queue.(existingRunEnqueuer)
	if !ok {
		return nil
	}
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		return fmt.Errorf("load resumed run: %w", err)
	}
	if run == nil {
		return nil
	}
	return s.enqueueExistingRunIfSupported(ctx, run)
}

func (s *Server) receiveWorkflowStepEventTrigger(
	ctx context.Context,
	trigger *domain.EventTrigger,
	payload json.RawMessage,
	now time.Time,
	eventKey string,
) error {
	scope, err := requestScopeIn(ctx, trigger.ProjectID)
	if err != nil {
		return err
	}
	if err := s.store.ReceiveEventAndCompleteStep(ctx, scope, trigger.ID, payload, now, trigger.WorkflowStepRunID); err != nil {
		return receiveEventAPIError(err, "failed to receive event")
	}

	markEventTriggerReceived(trigger, payload, now)
	if trigger.WorkflowRunID == "" || s.workflowCallback == nil {
		return nil
	}
	if err := s.workflowCallback.OnEventReceived(ctx, trigger); err != nil {
		slog.Error("event received but failed to resume workflow", "event_key", eventKey, "trigger_id", trigger.ID, "error", err)
	}
	return nil
}

func (s *Server) receiveStandaloneEventTrigger(
	ctx context.Context,
	trigger *domain.EventTrigger,
	payload json.RawMessage,
	now time.Time,
	eventKey string,
) error {
	scope, err := requestScopeIn(ctx, trigger.ProjectID)
	if err != nil {
		return err
	}
	if err := s.store.UpdateEventTriggerStatusFromScoped(
		ctx,
		scope,
		trigger.ID,
		domain.EventTriggerStatusWaiting,
		domain.EventTriggerStatusReceived,
		payload,
		&now,
		"",
	); err != nil {
		return receiveEventAPIError(err, "failed to update event trigger")
	}

	markEventTriggerReceived(trigger, payload, now)
	if err := s.resumeEventSource(ctx, trigger); err != nil {
		slog.Error("event received but failed to resume execution", "event_key", eventKey, "trigger_id", trigger.ID, "error", err)
	}
	return nil
}

func markEventTriggerReceived(trigger *domain.EventTrigger, payload json.RawMessage, now time.Time) {
	trigger.Status = domain.EventTriggerStatusReceived
	trigger.ResponsePayload = payload
	trigger.ReceivedAt = &now
}

func receiveEventAPIError(err error, fallback string) error {
	var notWaiting *store.RunNotWaitingError
	switch {
	case errors.Is(err, store.ErrEventTriggerConflict):
		return huma.Error409Conflict("event trigger is not in waiting state")
	case errors.As(err, &notWaiting):
		return invalidRunState(notWaiting.State, runOperationSendEvent)
	case errors.Is(err, store.ErrRunConflict):
		return huma.Error409Conflict("run is not waiting for this event")
	case errors.Is(err, store.ErrStepNotWaiting):
		return huma.Error409Conflict(store.ErrStepNotWaiting.Error())
	case errors.Is(err, store.ErrStepAwaitsApproval):
		return huma.Error409Conflict(store.ErrStepAwaitsApproval.Error())
	default:
		return huma.Error500InternalServerError(fallback)
	}
}

// eventNoLongerExpected reports that a wait, or what it holds, moved on before the event reached it.
func eventNoLongerExpected(err error) bool {
	return errors.Is(err, store.ErrEventTriggerConflict) || errors.Is(err, store.ErrRunConflict) ||
		errors.Is(err, store.ErrStepNotWaiting) || errors.Is(err, store.ErrStepAwaitsApproval)
}

// resumeEventSource tells a workflow that one of its steps received its event. A job run's wait is
// never resumed here: it is received in the transaction that queues the run.
func (s *Server) resumeEventSource(ctx context.Context, trigger *domain.EventTrigger) error {
	if trigger.SourceType != domain.EventSourceWorkflowStep || trigger.WorkflowStepRunID == "" || s.workflowCallback == nil {
		return nil
	}
	return s.workflowCallback.OnEventReceived(ctx, trigger)
}

type GetEventTriggerInput struct {
	EventKey string `path:"eventKey"`
}
type GetEventTriggerOutput struct {
	Body *domain.EventTrigger
}

func (s *Server) handleGetEventTrigger(ctx context.Context, input *GetEventTriggerInput) (*GetEventTriggerOutput, error) {
	if errMsg := validateEventKey(input.EventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	trigger, err := s.resolveEventTriggerByKey(ctx, input.EventKey, projectID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get event trigger")
	}
	if trigger == nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if err := requireProjectMatch(ctx, trigger.ProjectID); err != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAuditForProject(ctx, trigger.ProjectID, "get_event_trigger.project_match", "handleGetEventTrigger", "event_trigger", trigger.ID)
	}
	if err := requireEnvironmentMatch(ctx, trigger.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	return &GetEventTriggerOutput{Body: trigger}, nil
}

type CancelEventTriggerInput struct {
	EventKey string `path:"eventKey"`
}
type CancelEventTriggerOutput struct {
	Body *domain.EventTrigger
}

func (s *Server) handleCancelEventTrigger(ctx context.Context, input *CancelEventTriggerInput) (*CancelEventTriggerOutput, error) {
	if errMsg := validateEventKey(input.EventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	trigger, err := s.resolveEventTriggerByKey(ctx, input.EventKey, projectID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get event trigger")
	}
	if trigger == nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if err := requireProjectMatch(ctx, trigger.ProjectID); err != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAuditForProject(ctx, trigger.ProjectID, "cancel_event_trigger.project_match", "handleCancelEventTrigger", "event_trigger", trigger.ID)
	}
	if err := requireEnvironmentMatch(ctx, trigger.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if err := s.requireEventTriggerMutationPermission(ctx, trigger, eventTriggerMutationCancel); err != nil {
		return nil, err
	}
	if trigger.Status != domain.EventTriggerStatusWaiting {
		return nil, huma.Error409Conflict("event trigger is not in waiting state")
	}
	now := time.Now()
	triggerScope, err := requestScopeIn(ctx, trigger.ProjectID)
	if err != nil {
		return nil, err
	}
	projectScope, err := requestProjectScope(trigger.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.UpdateEventTriggerStatusFromScoped(ctx, triggerScope, trigger.ID, domain.EventTriggerStatusWaiting, domain.EventTriggerStatusCanceled, nil, nil, "canceled by user"); err != nil {
		if errors.Is(err, store.ErrEventTriggerConflict) {
			return nil, huma.Error409Conflict("event trigger is not in waiting state")
		}
		return nil, huma.Error500InternalServerError("failed to cancel event trigger")
	}
	trigger.Status = domain.EventTriggerStatusCanceled
	trigger.Error = "canceled by user"
	s.publishTriggerStatusChange(ctx, trigger)
	switch trigger.SourceType {
	case domain.EventSourceWorkflowStep:
		if trigger.WorkflowStepRunID != "" {
			if stepErr := s.store.UpdateStepRunStatusScoped(ctx, projectScope, trigger.WorkflowStepRunID, domain.StepFailed, map[string]any{"finished_at": now, "error": "event trigger canceled by user"}); stepErr != nil {
				slog.Error("failed to fail step after trigger cancel", "step_run_id", trigger.WorkflowStepRunID, "error", stepErr)
			} else if trigger.WorkflowRunID != "" && s.workflowCallback != nil {
				s.workflowCallback.OnStepFailed(ctx, trigger.WorkflowRunID, trigger.WorkflowStepRunID)
			}
		}
	case domain.EventSourceJobRun:
		if trigger.JobRunID != "" {
			scope, scopeErr := requestProjectScope(trigger.ProjectID)
			if scopeErr != nil {
				return nil, scopeErr
			}
			if runErr := s.store.UpdateRunStatusScoped(ctx, scope, trigger.JobRunID, domain.RunStateWaiting, domain.RunStateCanceled, nil); runErr != nil {
				slog.Error("failed to cancel job run after trigger cancel", "job_run_id", trigger.JobRunID, "error", runErr)
			}
		}
	}
	if s.metrics != nil {
		attrs := metric.WithAttributes(attribute.String("source_type", trigger.SourceType))
		s.metrics.EventTriggersTimedOut.Add(ctx, 1, attrs)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventTriggerCancelled, "event_trigger", trigger.ID, map[string]any{
		"event_key":   input.EventKey,
		"source_type": trigger.SourceType,
	})
	return &CancelEventTriggerOutput{Body: trigger}, nil
}

type ListEventTriggersInput struct {
	Status        string `query:"status"`
	WorkflowRunID string `query:"workflow_run_id"`
	SourceType    string `query:"source_type"`
	Limit         string `query:"limit"`
	Cursor        string `query:"cursor"`
}
type ListEventTriggersOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListEventTriggers(ctx context.Context, input *ListEventTriggersInput) (*ListEventTriggersOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	triggers, err := s.store.ListEventTriggersByProjectScoped(ctx, scope, input.Status, input.WorkflowRunID, input.SourceType, limit+1, cursor)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list event triggers")
	}
	return &ListEventTriggersOutput{Body: paginatedResult(triggers, limit, func(t domain.EventTrigger) string {
		return rowCursor(t.RequestedAt, t.ID)
	})}, nil
}

func payloadsMatch(a, b json.RawMessage) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	if bytes.Equal(a, b) {
		return true
	}
	a = bytes.TrimSpace(a)
	b = bytes.TrimSpace(b)
	if bytes.Equal(a, b) {
		return true
	}
	if payloadHasJSONWhitespace(a) || payloadHasJSONWhitespace(b) {
		if payloadsEqualIgnoringJSONWhitespace(a, b) && json.Valid(a) {
			return true
		}
	}
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return false
	}
	return jsonValuesEqual(va, vb)
}

func jsonValuesEqual(a, b any) bool {
	switch av := a.(type) {
	case nil:
		return b == nil
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case float64:
		bv, ok := b.(float64)
		return ok && av == bv
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonValuesEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for key, aValue := range av {
			bValue, ok := bv[key]
			if !ok || !jsonValuesEqual(aValue, bValue) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func payloadHasJSONWhitespace(payload []byte) bool {
	for _, c := range payload {
		if isJSONWhitespace(c) {
			return true
		}
	}
	return false
}

func payloadsEqualIgnoringJSONWhitespace(a, b []byte) bool {
	var ai, bi int
	var aInString, bInString bool
	var aEscaped, bEscaped bool
	for {
		ab, aok := nextJSONPayloadByte(a, &ai, &aInString, &aEscaped)
		bb, bok := nextJSONPayloadByte(b, &bi, &bInString, &bEscaped)
		if !aok || !bok {
			return aok == bok
		}
		if ab != bb {
			return false
		}
	}
}

func nextJSONPayloadByte(payload []byte, index *int, inString *bool, escaped *bool) (byte, bool) {
	for *index < len(payload) {
		c := payload[*index]
		*index = *index + 1
		if !*inString && isJSONWhitespace(c) {
			continue
		}
		if *inString {
			switch {
			case *escaped:
				*escaped = false
			case c == '\\':
				*escaped = true
			case c == '"':
				*inString = false
			}
		} else if c == '"' {
			*inString = true
		}
		return c, true
	}
	return 0, false
}

func isJSONWhitespace(c byte) bool {
	return c == ' ' || c == '\n' || c == '\r' || c == '\t'
}

type GetEventTriggerStatsInput struct{}
type GetEventTriggerStatsOutput struct {
	Body any
}

func (s *Server) handleGetEventTriggerStats(ctx context.Context, _ *GetEventTriggerStatsInput) (*GetEventTriggerStatsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	stats, err := s.store.GetEventTriggerStatsScoped(ctx, scope)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get event trigger stats")
	}
	return &GetEventTriggerStatsOutput{Body: stats}, nil
}

func senderIdentity(ctx context.Context) string {
	if pid := projectIDFromContext(ctx); pid != "" {
		return "api-key:" + pid
	}
	return "internal"
}

type SendEventByPrefixInput struct {
	Prefix string `path:"prefix"`
	Body   SendEventRequest
}
type SendEventByPrefixOutput struct {
	Body map[string]any
}

func (s *Server) handleSendEventByPrefix(ctx context.Context, input *SendEventByPrefixInput) (*SendEventByPrefixOutput, error) {
	prefix := input.Prefix
	if errMsg := validateEventKey(prefix); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	req := input.Body
	if err := validatePayloadSize(req.Payload); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	listScope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	triggers, err := s.store.ListEventTriggersByKeyPrefixScoped(ctx, listScope, prefix)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list triggers by prefix")
	}
	filtered := triggers[:0]
	for i := range triggers {
		if envErr := requireEnvironmentMatch(ctx, triggers[i].EnvironmentID); envErr != nil {
			continue
		}
		if err := s.requireEventTriggerMutationPermission(ctx, &triggers[i], eventTriggerMutationSend); err != nil {
			continue
		}
		if match, err := eventfilter.Eval(triggers[i].FilterExpr, req.Payload); err != nil || !match {
			continue
		}
		filtered = append(filtered, triggers[i])
	}
	triggers = filtered
	if len(triggers) == 0 {
		return &SendEventByPrefixOutput{Body: map[string]any{"resolved": 0, "triggers": []any{}}}, nil
	}
	now := time.Now()
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	resolved := s.receiveEventTriggers(ctx, scope, triggers, req.Payload, now, senderIdentity(ctx))
	if s.metrics != nil {
		for _, t := range resolved {
			attrs := metric.WithAttributes(attribute.String("source_type", t.SourceType))
			s.metrics.EventTriggersReceived.Add(ctx, 1, attrs)
			s.metrics.EventTriggerWaitDuration.Record(ctx, now.Sub(t.RequestedAt).Seconds(), attrs)
		}
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSentByPrefix, "event_trigger", "", map[string]any{
		"prefix":        prefix,
		"trigger_count": len(resolved),
		"payload_size":  len(req.Payload),
	})
	return &SendEventByPrefixOutput{Body: map[string]any{"resolved": len(resolved), "triggers": resolved}}, nil
}

// eventBatchReceiver is a workflow callback that resumes many event waits of workflow steps in a
// number of statements that does not grow with them.
type eventBatchReceiver interface {
	ReceiveEvents(
		ctx context.Context,
		scope store.TenantScope,
		waits []store.EventStepWait,
		payload json.RawMessage,
		receivedAt time.Time,
		sentBy string,
	) ([]store.EventStepWait, error)
}

// receiveEventTriggers delivers payload to each wait and returns those it received, in order. The
// wait of a workflow step is received together with the others of its kind, and its workflow moves
// on in the same transactions, so a wait whose workflow cannot move keeps waiting. The wait of a job
// run is received in the transaction that moves its run, as a single send does. Waits that hold
// nothing are marked together.
func (s *Server) receiveEventTriggers(
	ctx context.Context,
	scope store.TenantScope,
	triggers []domain.EventTrigger,
	payload json.RawMessage,
	now time.Time,
	sentBy string,
) []domain.EventTrigger {
	received := make(map[string]bool, len(triggers))
	batched := make(map[string]bool)
	var stepWaits []store.EventStepWait
	if batcher, ok := s.workflowCallback.(eventBatchReceiver); ok {
		for i := range triggers {
			trigger := &triggers[i]
			if trigger.SourceType == domain.EventSourceWorkflowStep && trigger.WorkflowStepRunID != "" && trigger.WorkflowRunID != "" {
				stepWaits = append(stepWaits, store.EventStepWait{TriggerID: trigger.ID, StepRunID: trigger.WorkflowStepRunID})
			}
		}
		var done []store.EventStepWait
		var err error
		if len(stepWaits) > 0 {
			done, err = batcher.ReceiveEvents(ctx, scope, stepWaits, payload, now, sentBy)
		}
		switch {
		case errors.Is(err, workflow.ErrEventBatchUnsupported):
			stepWaits = nil
		case err != nil:
			logBatchReceiveFailure(ctx, err, len(stepWaits)-len(done))
		}
		for _, wait := range done {
			received[wait.TriggerID] = true
		}
		for _, wait := range stepWaits {
			batched[wait.TriggerID] = true
		}
	}

	var others []string
	for i := range triggers {
		trigger := &triggers[i]
		if batched[trigger.ID] {
			continue
		}
		var err error
		switch {
		case trigger.SourceType == domain.EventSourceJobRun && trigger.JobRunID != "":
			err = s.store.ReceiveEventAndRequeueRun(ctx, scope, trigger.ID, payload, now, trigger.JobRunID)
		case trigger.SourceType == domain.EventSourceWorkflowStep && trigger.WorkflowStepRunID != "":
			err = s.store.ReceiveEventAndCompleteStep(ctx, scope, trigger.ID, payload, now, trigger.WorkflowStepRunID)
		default:
			others = append(others, trigger.ID)
			continue
		}
		if err != nil {
			if !eventNoLongerExpected(err) {
				slog.Error("failed to receive event by prefix", "trigger_id", trigger.ID, "source_type", trigger.SourceType, "error", err)
			}
			continue
		}
		received[trigger.ID] = true
		if err := s.store.SetEventTriggerSentBy(ctx, scope, trigger.ID, sentBy); err != nil {
			slog.Warn("failed to set sent_by", "trigger_id", trigger.ID, "error", err)
		}
		if trigger.SourceType != domain.EventSourceJobRun {
			continue
		}
		if err := s.enqueueExistingReadyRun(ctx, trigger.JobRunID); err != nil {
			slog.Error("failed to enqueue resumed run", "trigger_id", trigger.ID, "job_run_id", trigger.JobRunID, "error", err)
		}
	}
	if len(others) > 0 {
		marked, err := s.store.BatchReceiveEventTriggers(ctx, scope, others, payload, now, sentBy)
		if err != nil {
			slog.Error("batch receive failed", "trigger_count", len(others), "error", err)
		}
		for _, id := range marked {
			received[id] = true
		}
	}

	resolved := make([]domain.EventTrigger, 0, len(received))
	for i := range triggers {
		trigger := &triggers[i]
		if !received[trigger.ID] {
			continue
		}
		markEventTriggerReceived(trigger, payload, now)
		trigger.SentBy = sentBy
		if !batched[trigger.ID] {
			if err := s.resumeEventSource(ctx, trigger); err != nil {
				slog.Error("failed to resume event source by prefix", "trigger_id", trigger.ID, "project_id", trigger.ProjectID, "event_key", trigger.EventKey, "error", err)
			}
		}
		s.publishTriggerStatusChange(ctx, trigger)
		resolved = append(resolved, *trigger)
	}
	return resolved
}

// logBatchReceiveFailure says why a send resumed fewer workflow waits than it matched. The waits it
// did not resume are still waiting, so the sender can send again. A project over its enqueue rate
// is not an error of the server.
func logBatchReceiveFailure(ctx context.Context, err error, unresumed int) {
	if errors.Is(err, queue.ErrEnqueueThrottled) {
		slog.WarnContext(ctx, "event send resumed part of its waits: project is over its enqueue rate",
			"unresumed", unresumed, "error", err)
		return
	}
	slog.ErrorContext(ctx, "failed to resume event waits by prefix", "unresumed", unresumed, "error", err)
}

type purgeEventTriggersRequest struct {
	OlderThanDays int  `json:"older_than_days"`
	DryRun        bool `json:"dry_run"`
}
type PurgeEventTriggersInput struct {
	Body purgeEventTriggersRequest
}
type PurgeEventTriggersOutput struct {
	Body map[string]any
}

func (s *Server) handlePurgeEventTriggers(ctx context.Context, input *PurgeEventTriggersInput) (*PurgeEventTriggersOutput, error) {
	req := input.Body
	if req.OlderThanDays < 1 {
		return nil, huma.Error400BadRequest("older_than_days must be >= 1")
	}
	if req.OlderThanDays > maxEventTriggerPurgeDays {
		return nil, huma.Error400BadRequest(fmt.Sprintf("older_than_days must be <= %d", maxEventTriggerPurgeDays))
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	before := time.Now().Add(-time.Duration(req.OlderThanDays) * 24 * time.Hour)
	if req.DryRun {
		count, err := s.store.CountEventTriggersFinishedBeforeForProject(ctx, scope, before)
		if err != nil {
			return nil, huma.Error500InternalServerError("failed to count triggers")
		}
		s.emitAuditEvent(ctx, domain.AuditActionEventTriggerPurged, "event_trigger", "", map[string]any{
			"dry_run":         true,
			"would_delete":    count,
			"older_than_days": req.OlderThanDays,
		})
		return &PurgeEventTriggersOutput{Body: map[string]any{"dry_run": true, "would_delete": count}}, nil
	}
	deleted, err := s.store.DeleteEventTriggersFinishedBeforeForProject(ctx, scope, before, 10000)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to purge triggers")
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventTriggerPurged, "event_trigger", "", map[string]any{
		"deleted":         deleted,
		"older_than_days": req.OlderThanDays,
	})
	return &PurgeEventTriggersOutput{Body: map[string]any{"deleted": deleted}}, nil
}
