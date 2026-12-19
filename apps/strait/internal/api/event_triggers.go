package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/store"
)

const maxEventTriggerPurgeDays = 36500

// SendEventRequest is the payload for POST /v1/events/{eventKey}/send.
type SendEventRequest struct {
	Payload json.RawMessage `json:"payload,omitempty"`
}

const (
	maxEventKeyLength = 512
	// eventTriggerPurgeBatch is the most one purge request deletes.
	eventTriggerPurgeBatch = 10000
)

func validateEventKey(key string) string {
	if key == "" {
		return "event key is required"
	}
	if len(key) > maxEventKeyLength {
		return "event key must be at most 512 characters"
	}
	for i := range len(key) {
		if key[i] < ' ' {
			return "event key contains invalid characters (control characters not allowed)"
		}
	}
	return ""
}

// serverEventKeyReason is why a caller may not name a key of the server.
const serverEventKeyReason = "event keys that start with " + domain.SpawnAwaitEventKeyPrefix +
	" belong to the server, which ends the wait of a run for its child with them"

// validateCallerEventKey is validateEventKey for a key a caller sends an event on or waits on.
// Keys that start with spawn-await: are written by the server only: an event on one would end the
// wait of a run for its child before the child ended.
func validateCallerEventKey(key string) string {
	if msg := validateEventKey(key); msg != "" {
		return msg
	}
	if strings.HasPrefix(key, domain.SpawnAwaitEventKeyPrefix) {
		return serverEventKeyReason
	}
	return ""
}

type SendEventInput struct {
	EventKey string `path:"eventKey"`
	Body     SendEventRequest
}

// resolveEventTriggerByKey resolves the wait of an event key: the newest open one that the caller's
// environment covers, or the newest that ended when none is open. triggerID, when set, names one of
// the waits of the key. The lookup without a project is for the projectless internal caller only:
// two projects may use one key.
func (s *Server) resolveEventTriggerByKey(ctx context.Context, eventKey, projectID, triggerID string) (*domain.EventTrigger, error) {
	if projectID == "" {
		return s.eventTriggerStore().GetEventTriggerByEventKey(ctx, eventKey)
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	waits, err := s.eventTriggerStore().ListWaitsOfKeyScoped(ctx, scope, eventKey, triggerID, 1)
	if err != nil || len(waits) == 0 {
		return nil, err
	}
	return &waits[0], nil
}

// SendEventResponse says that an event is stored. Its waits are woken after the answer.
type SendEventResponse struct {
	EventID  string `json:"event_id" doc:"The stored event. A wait it ends carries its payload"`
	EventKey string `json:"event_key"`
}

type SendEventOutput struct {
	Body SendEventResponse
}

// eventReach is which waits this caller may end. It is stored with the event and checked when its
// waits are found, also for one that opens later.
func (s *Server) eventReach(ctx context.Context) domain.EventReach {
	environmentID := environmentIDFromContext(ctx)
	return domain.EventReach{
		EnvironmentID:  environmentID,
		AnyEnvironment: environmentID == "",
		Jobs:           s.hasProjectPermission(ctx, domain.ScopeJobsTrigger),
		Pipelines:      s.hasProjectPermission(ctx, domain.ScopePipelinesTrigger),
	}
}

// newKeyEvent checks what every send checks and returns the event of this caller with its project.
func (s *Server) newKeyEvent(ctx context.Context, key string, payload json.RawMessage) (*domain.KeyEvent, store.ProjectScope, error) {
	if errMsg := validateCallerEventKey(key); errMsg != "" {
		return nil, store.ProjectScope{}, huma.Error400BadRequest(errMsg)
	}
	if err := validatePayloadSize(payload); err != nil {
		return nil, store.ProjectScope{}, huma.Error400BadRequest(err.Error())
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, store.ProjectScope{}, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, store.ProjectScope{}, err
	}
	reach := s.eventReach(ctx)
	if !reach.Jobs && !reach.Pipelines {
		return nil, store.ProjectScope{}, huma.Error403Forbidden(
			"insufficient permissions: requires " + domain.ScopeJobsTrigger + " or " + domain.ScopePipelinesTrigger)
	}
	return &domain.KeyEvent{ProjectID: projectID, EventKey: key, Payload: payload, Reach: reach, SentBy: senderIdentity(ctx)}, scope, nil
}

// handleSendEvent stores an event for the waits on its key. It ends every open wait on the key that
// the caller reaches and its payload fits, and it is kept for a run that exists now and waits later.
func (s *Server) handleSendEvent(ctx context.Context, input *SendEventInput) (*SendEventOutput, error) {
	event, scope, err := s.newKeyEvent(ctx, input.EventKey, input.Body.Payload)
	if err != nil {
		return nil, err
	}
	if err := s.admitStoredEvent(ctx, event.ProjectID); err != nil {
		return nil, err
	}
	if err := s.eventTriggerStore().SendKeyEvent(ctx, scope, event); err != nil {
		return nil, internalError("failed to send the event", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSent, fieldEvent, event.ID, map[string]any{
		fieldEventKey:    event.EventKey,
		fieldPayloadSize: len(event.Payload),
	})
	return &SendEventOutput{Body: SendEventResponse{EventID: event.ID, EventKey: event.EventKey}}, nil
}

type GetEventTriggerInput struct {
	EventKey  string `path:"eventKey"`
	TriggerID string `query:"trigger_id" doc:"One of the waits on the key. Without it the newest open one is returned, or the newest that ended"`
}
type GetEventTriggerOutput struct {
	Body *domain.EventTrigger
}

func (s *Server) handleGetEventTrigger(ctx context.Context, input *GetEventTriggerInput) (*GetEventTriggerOutput, error) {
	if errMsg := validateEventKey(input.EventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	trigger, err := s.ownedEventTrigger(ctx, input.EventKey, input.TriggerID, "get_event_trigger.project_match", "handleGetEventTrigger")
	if err != nil {
		return nil, err
	}
	return &GetEventTriggerOutput{Body: redactedEventTrigger(trigger)}, nil
}

type CancelEventTriggerInput struct {
	EventKey  string `path:"eventKey"`
	TriggerID string `query:"trigger_id" doc:"The wait to cancel. Required when more than one wait is open on the key"`
}
type CancelEventTriggerOutput struct {
	Body *domain.EventTrigger
}

//nolint:gocognit,gocyclo,maintidx,cyclop // Tenant checks and the durable cancellation of the waiter stay together.
func (s *Server) handleCancelEventTrigger(ctx context.Context, input *CancelEventTriggerInput) (*CancelEventTriggerOutput, error) {
	if errMsg := validateEventKey(input.EventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	trigger, err := s.ownedEventTrigger(ctx, input.EventKey, input.TriggerID, "cancel_event_trigger.project_match", "handleCancelEventTrigger")
	if err != nil {
		return nil, err
	}
	required := domain.ScopeJobsWrite
	if trigger.SourceType == domain.EventSourcePipelineStep {
		required = domain.ScopePipelinesWrite
	}
	if !s.hasProjectPermission(ctx, required) {
		return nil, huma.Error403Forbidden("insufficient permissions: requires " + required)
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
	if input.TriggerID == "" {
		waits, err := s.eventTriggerStore().ListWaitsOfKeyScoped(ctx, triggerScope, input.EventKey, "", 2)
		if err != nil {
			return nil, internalError("failed to cancel event trigger", err)
		}
		if len(waits) > 1 && waits[1].Status == domain.EventTriggerStatusWaiting {
			return nil, huma.Error409Conflict("more than one wait is open on this event key: name one with trigger_id")
		}
	}
	// The run comes before its wait, as it does for an event and a timeout, so the first of them wins
	// and none waits for another in a circle.
	if err := s.eventTriggerStore().LockRunOfEventWait(ctx, trigger.ID); err != nil {
		return nil, internalError("failed to cancel event trigger", err)
	}
	if err := s.eventTriggerStore().UpdateEventTriggerStatusFromScoped(ctx, triggerScope, trigger.ID, domain.EventTriggerStatusWaiting, domain.EventTriggerStatusCanceled, nil, nil, "canceled by user"); err != nil {
		if errors.Is(err, store.ErrEventTriggerConflict) {
			return nil, huma.Error409Conflict("event trigger is not in waiting state")
		}
		return nil, internalError("failed to cancel event trigger", err)
	}
	trigger.Status = domain.EventTriggerStatusCanceled
	trigger.Error = "canceled by user"
	// The streams hear of the cancel once it has committed: one that rolls back leaves the wait open.
	canceled := *trigger
	publish := func(ctx context.Context) { s.publishTriggerStatusChange(ctx, &canceled) }
	if !registerTxCompletionHooks(ctx, publish, nil) {
		publish(ctx)
	}
	switch trigger.SourceType {
	case domain.EventSourcePipelineStep:
		if trigger.PipelineStepRunID != "" {
			if stepErr := s.pipelineRunStore().UpdateStepRunStatusScoped(ctx, projectScope, trigger.PipelineStepRunID, domain.StepFailed, map[string]any{fieldFinishedAt: now, fieldError: "event trigger canceled by user"}); stepErr != nil {
				slog.Error("failed to fail step after trigger cancel", "step_run_id", trigger.PipelineStepRunID, fieldError, stepErr)
			} else if trigger.PipelineRunID != "" && s.pipelineCallback != nil {
				s.pipelineCallback.OnStepFailed(ctx, trigger.PipelineRunID, trigger.PipelineStepRunID)
			}
		}
	case domain.EventSourceJobRun:
		if trigger.JobRunID != "" {
			scope, scopeErr := requestProjectScope(trigger.ProjectID)
			if scopeErr != nil {
				return nil, scopeErr
			}
			if runErr := s.runStore().UpdateRunStatusScoped(ctx, scope, trigger.JobRunID, domain.RunStateWaiting, domain.RunStateCanceled, nil); runErr != nil {
				slog.Error("failed to cancel job run after trigger cancel", "job_run_id", trigger.JobRunID, fieldError, runErr)
			}
		}
	}
	if s.metrics != nil {
		attrs := metric.WithAttributes(attribute.String("source_type", trigger.SourceType))
		s.metrics.EventTriggersTimedOut.Add(ctx, 1, attrs)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventTriggerCancelled, "event_trigger", trigger.ID, map[string]any{
		fieldEventKey: input.EventKey,
		"source_type": trigger.SourceType,
	})
	return &CancelEventTriggerOutput{Body: redactedEventTrigger(trigger)}, nil
}

type ListEventTriggersInput struct {
	Status        string `query:"status"`
	PipelineRunID string `query:"pipeline_run_id"`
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
	triggers, err := s.eventTriggerStore().ListEventTriggersByProjectScoped(ctx, scope, input.Status, input.PipelineRunID, input.SourceType, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list event triggers", err)
	}
	return &ListEventTriggersOutput{Body: paginatedResult(redactedEventTriggers(triggers), limit, func(t domain.EventTrigger) string {
		return rowCursor(t.RequestedAt, t.ID)
	})}, nil
}

type (
	GetEventTriggerStatsInput  struct{}
	GetEventTriggerStatsOutput struct {
		Body any
	}
)

func (s *Server) handleGetEventTriggerStats(ctx context.Context, _ *GetEventTriggerStatsInput) (*GetEventTriggerStatsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	stats, err := s.eventTriggerStore().GetEventTriggerStatsScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get event trigger stats", err)
	}
	return &GetEventTriggerStatsOutput{Body: stats}, nil
}

func senderIdentity(ctx context.Context) string {
	if pid := projectIDFromContext(ctx); pid != "" {
		return "api-key:" + pid
	}
	return wordInternal
}

type SendEventByPrefixInput struct {
	Prefix string `path:"prefix"`
	After  string `query:"after" maxLength:"512" doc:"Event key to start after, as next_after of the previous answer. Leave it out for the first send"`
	Body   SendEventRequest
}

type SendEventByPrefixOutput struct {
	Body SendEventByPrefixResponse
}

// SendEventByPrefixResponse says how many events one send by prefix stored.
type SendEventByPrefixResponse struct {
	Sent int64 `json:"sent" doc:"Events stored, one for each key with the prefix that a wait is open on"`
	More bool  `json:"more" doc:"True when keys with the prefix after next_after still have an open wait: send again with after=next_after"`
	// NextAfter is the last key this send stored, set only with More.
	NextAfter string `json:"next_after,omitempty" doc:"The last key stored. Pass it as the after query parameter to reach the keys that are left"`
}

func (s *Server) handleSendEventByPrefix(ctx context.Context, input *SendEventByPrefixInput) (*SendEventByPrefixOutput, error) {
	event, scope, err := s.newKeyEvent(ctx, input.Prefix, input.Body.Payload)
	if err != nil {
		return nil, err
	}
	if err := s.admitStoredEvent(ctx, event.ProjectID); err != nil {
		return nil, err
	}
	result, err := s.eventTriggerStore().SendPrefixEvents(ctx, scope, input.Prefix, input.After, event)
	if err != nil {
		return nil, internalError("failed to send the event", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSentByPrefix, fieldEvent, "", map[string]any{
		"prefix":         input.Prefix,
		"event_count":    result.Sent,
		"more":           result.More,
		fieldPayloadSize: len(event.Payload),
	})
	return &SendEventByPrefixOutput{Body: SendEventByPrefixResponse{Sent: result.Sent, More: result.More, NextAfter: result.Next}}, nil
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
		count, err := s.eventTriggerStore().CountEventTriggersFinishedBeforeForProject(ctx, scope, before)
		if err != nil {
			return nil, internalError("failed to count triggers", err)
		}
		s.emitAuditEvent(ctx, domain.AuditActionEventTriggerPurged, "event_trigger", "", map[string]any{
			"dry_run":         true,
			"would_delete":    count,
			"older_than_days": req.OlderThanDays,
		})
		return &PurgeEventTriggersOutput{Body: map[string]any{"dry_run": true, "would_delete": count}}, nil
	}
	deleted, err := s.eventTriggerStore().DeleteEventTriggersFinishedBeforeForProject(ctx, scope, before, eventTriggerPurgeBatch)
	if err != nil {
		return nil, internalError("failed to purge triggers", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventTriggerPurged, "event_trigger", "", map[string]any{
		fieldDeleted:      deleted,
		"older_than_days": req.OlderThanDays,
	})
	return &PurgeEventTriggersOutput{Body: map[string]any{
		fieldDeleted: deleted, fieldHasMore: deleted >= eventTriggerPurgeBatch,
	}}, nil
}
