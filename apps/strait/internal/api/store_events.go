package api

import (
	"context"
	"encoding/json"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the events area: event triggers, and event sources with their
// subscriptions.

// EventTriggerStore is what the event trigger handlers need.
type EventTriggerStore interface {
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
	GetEventTriggerByEventKey(ctx context.Context, eventKey string) (*domain.EventTrigger, error)
	GetEventTriggerByEventKeyForProject(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error)
	UpdateEventTriggerStatus(ctx context.Context, id string, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	UpdateEventTriggerStatusFromScoped(
		ctx context.Context,
		scope store.TenantScope,
		id string,
		from string,
		status string,
		responsePayload json.RawMessage,
		receivedAt *time.Time,
		errMsg string,
	) error
	ListEventTriggersByProjectScoped(
		ctx context.Context,
		scope store.TenantScope,
		status, workflowRunID, sourceType string,
		limit int,
		cursor *domain.PageCursor,
	) ([]domain.EventTrigger, error)
	ListEventTriggersByKeyPrefixScoped(ctx context.Context, scope store.ProjectScope, prefix string) ([]domain.EventTrigger, error)
	CancelEventTriggersByWorkflowRunScoped(ctx context.Context, scope store.TenantScope, workflowRunID string) (int64, error)
	ReceiveEventAndCompleteStep(ctx context.Context, scope store.TenantScope, triggerID string, payload json.RawMessage, receivedAt time.Time, stepRunID string) error
	ReceiveEventAndRequeueRun(ctx context.Context, scope store.TenantScope, triggerID string, payload json.RawMessage, receivedAt time.Time, jobRunID string) error
	SetEventTriggerSentBy(ctx context.Context, scope store.TenantScope, id, sentBy string) error
	GetEventTriggerStatsScoped(ctx context.Context, scope store.TenantScope) (*store.EventTriggerStats, error)
	BatchReceiveEventTriggers(ctx context.Context, scope store.TenantScope, triggerIDs []string, payload json.RawMessage, receivedAt time.Time, sentBy string) ([]string, error)
	DeleteEventTriggersFinishedBeforeForProject(ctx context.Context, scope store.TenantScope, before time.Time, limit int) (int64, error)
	CountEventTriggersFinishedBeforeForProject(ctx context.Context, scope store.TenantScope, before time.Time) (int64, error)
	CountActiveEventTriggersByProject(ctx context.Context, projectID string) (int, error)
}

// EventSourceStore is what the event source and event dispatch handlers need.
type EventSourceStore interface {
	CreateEventSource(ctx context.Context, src *domain.EventSource) error
	GetEventSourceScoped(ctx context.Context, scope store.ProjectScope, sourceID string) (*domain.EventSource, error)
	GetEventSourceByNameScoped(ctx context.Context, scope store.ProjectScope, name string) (*domain.EventSource, error)
	ListEventSourcesScoped(ctx context.Context, scope store.ProjectScope) ([]domain.EventSource, error)
	UpdateEventSource(ctx context.Context, sourceID, projectID string, patch map[string]any) error
	DeleteEventSource(ctx context.Context, sourceID, projectID string) error
	CreateEventSubscription(ctx context.Context, sub *domain.EventSubscription) error
	GetEventSubscription(ctx context.Context, scope store.TenantScope, subID string) (*domain.EventSubscription, error)
	ListEventSubscriptionsBySource(ctx context.Context, scope store.TenantScope, sourceID string) ([]domain.EventSubscription, error)
	DeleteEventSubscription(ctx context.Context, scope store.TenantScope, subID string) error
	AcceptEvent(ctx context.Context, scope store.ProjectScope, event *domain.InboundEvent, window time.Duration) (bool, error)
	SetEventOutcomes(ctx context.Context, scope store.ProjectScope, eventID string, outcomes []domain.InboundEventOutcome) error
}

var (
	_ EventTriggerStore = (*store.Queries)(nil)
	_ EventSourceStore  = (*store.Queries)(nil)
)

func (s *Server) eventTriggerStore() EventTriggerStore { return s.store }

func (s *Server) eventSourceStore() EventSourceStore { return s.store }
