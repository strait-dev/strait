package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
)

const resourceEventTrigger = "event_subscription"

// eventTriggerStore is what the routes of event triggers need of the store.
type eventTriggerStore interface {
	ListEventSubscriptions(ctx context.Context, scope store.TenantScope, filter store.EventSubscriptionFilter) ([]domain.EventSubscription, error)
	CreateEventSubscription(ctx context.Context, sub *domain.EventSubscription) error
	DeleteEventSubscription(ctx context.Context, scope store.TenantScope, subID string) error
	GetEventSubscription(ctx context.Context, scope store.TenantScope, subID string) (*domain.EventSubscription, error)
	LockEventSubscription(ctx context.Context, scope store.TenantScope, subID string) (*domain.EventSubscription, error)
	UpdateEventSubscription(ctx context.Context, scope store.TenantScope, sub *domain.EventSubscription) (*domain.EventSubscription, error)
}

var _ eventTriggerStore = (*store.Queries)(nil)

// eventTriggersAPI has the rules that start a target for the events of a source. Nothing checks the sender of an event for the target, so
// whoever lets a trigger start its target asks for that permission (P7-D22).
type eventTriggersAPI struct{ s *Server }

func (a eventTriggersAPI) register(t *Table) {
	Add(t, Op[listEventTriggersInput, listEventTriggersOutput]{
		ID: "list-event-triggers", Method: http.MethodGet, Path: pathEventTriggers,
		Summary: "List event triggers", Tag: tagEventSources,
		Description: "Returns the event triggers of the project, newest first. An API key bound to one environment sees those that start something of that environment or of the whole project.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.list,
	})

	Add(t, Op[createEventTriggerInput, eventTriggerOutput]{
		ID: "create-event-trigger", Method: http.MethodPost, Path: pathEventTriggers,
		Summary: "Create an event trigger", Tag: tagEventSources,
		Description: "Creates the rule that starts a job, a pipeline or a workflow for the events of a source. It also needs the permission to trigger the target. An API key bound to one environment gets 404 for a target that is not in that environment.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: a.create,
	})

	Add(t, Op[eventTriggerInput, eventTriggerOutput]{
		ID: "get-event-trigger", Method: http.MethodGet, Path: pathEventTrigger,
		Summary: "Get an event trigger", Tag: tagEventSources,
		Plane: PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.get,
	})

	Add(t, Op[updateEventTriggerInput, eventTriggerOutput]{
		ID: "update-event-trigger", Method: http.MethodPatch, Path: pathEventTrigger,
		Summary: "Change an event trigger", Tag: tagEventSources,
		Description: "Changes the fields that are sent. The event source stays. It also needs the permission to trigger the target, unless it only turns the trigger off. An API key bound to one environment changes no trigger of the whole project.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: a.update,
	})

	Add(t, Op[eventTriggerInput, struct{}]{
		ID: "delete-event-trigger", Method: http.MethodDelete, Path: pathEventTrigger,
		Summary: "Delete an event trigger", Tag: tagEventSources,
		Description: "Deletes the rule. Runs that it started stay. An API key bound to one environment deletes no trigger of the whole project.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.remove,
	})
}

// EventTriggerResponse is the rule that starts a target for the events of a source.
type EventTriggerResponse struct {
	ID            string          `json:"id"`
	EventSourceID string          `json:"event_source_id"`
	Target        Target          `json:"target"`
	Filter        json.RawMessage `json:"filter,omitempty" doc:"Which events start the target. Absent for every event of the source."`
	Enabled       bool            `json:"enabled"`
	CreatedBy     string          `json:"created_by,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
}

type eventTriggerInput struct {
	ID string `path:"event_trigger_id"`
}

type eventTriggerOutput struct{ Body *EventTriggerResponse }

type listEventTriggersInput struct {
	SourceID string `query:"event_source_id" doc:"Only the triggers of one event source"`
	Kind     string `query:"kind" enum:"job,pipeline,workflow" doc:"Only the triggers of one kind of target"`
	TargetID string `query:"target_id" doc:"Only the triggers that start one job, pipeline or workflow"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

type listEventTriggersOutput struct{ Body Page[*EventTriggerResponse] }

// CreateEventTriggerRequest is the body of a new event trigger.
type CreateEventTriggerRequest struct {
	EventSourceID string          `json:"event_source_id" validate:"required"`
	Target        Target          `json:"target"`
	Filter        json.RawMessage `json:"filter,omitempty" doc:"Which events start the target. Every event of the source when it is left out."`
	Enabled       *bool           `json:"enabled,omitempty" doc:"true when it is left out."`
}

type createEventTriggerInput struct{ Body CreateEventTriggerRequest }

// UpdateEventTriggerRequest is the body of a change. A field that is left out stays.
type UpdateEventTriggerRequest struct {
	Target  *Target          `json:"target,omitempty" patch:"set"`
	Filter  *json.RawMessage `json:"filter,omitempty" doc:"Replaces the filter. Null removes it, and then every event of the source starts the target."`
	Enabled *bool            `json:"enabled,omitempty" patch:"set"`
}

type updateEventTriggerInput struct {
	ID   string `path:"event_trigger_id"`
	Body UpdateEventTriggerRequest
}

func eventTriggerResponse(e *domain.EventSubscription) *EventTriggerResponse {
	return &EventTriggerResponse{
		ID: e.ID, EventSourceID: e.SourceID,
		Target: targetOf(e.TargetType, e.TargetID), Filter: e.FilterExpr, Enabled: e.Enabled, CreatedBy: e.CreatedBy, CreatedAt: e.CreatedAt,
	}
}

func (a eventTriggersAPI) list(ctx context.Context, input *listEventTriggersInput) (*listEventTriggersOutput, error) {
	triggers, scope, err := areaRead[eventTriggerStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	kind, targetID, err := targetFilter(input.Kind, input.TargetID)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if input.SourceID != "" {
		projectID := scope.ProjectID() //nolint:nilaway // areaRead gives a scope whenever it gives no error.
		if err := a.checkSource(ctx, projectID, input.SourceID); err != nil {
			return nil, err
		}
	}
	filter := store.EventSubscriptionFilter{SourceID: input.SourceID, TargetType: string(kind), TargetID: targetID, Limit: limit + 1, Cursor: cursor}
	page, err := triggers.ListEventSubscriptions(ctx, scope, filter) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, internalError("failed to list event triggers", err)
	}
	return &listEventTriggersOutput{Body: pageOf(page, limit, eventTriggerResponse, func(e *domain.EventSubscription) string {
		return rowCursor(e.CreatedAt, e.ID)
	})}, nil
}

// checkSource refuses an event source that is not the project's.
func (a eventTriggersAPI) checkSource(ctx context.Context, projectID, sourceID string) error {
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	if _, err := a.s.eventSourceStore().GetEventSourceScoped(ctx, scope, sourceID); err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return huma.Error404NotFound("event source not found")
		}
		return internalError("failed to get event source", err)
	}
	return nil
}

func (a eventTriggersAPI) create(ctx context.Context, input *createEventTriggerInput) (*eventTriggerOutput, error) {
	req := &input.Body
	if err := req.Target.check(); err != nil {
		return nil, err
	}
	trigger := &domain.EventSubscription{
		SourceID: req.EventSourceID, TargetType: string(req.Target.Kind), TargetID: req.Target.ID,
		FilterExpr: noJSONNull(req.Filter), Enabled: req.Enabled == nil || *req.Enabled, CreatedBy: actorFromContext(ctx),
	}
	if err := eventfilter.Validate(trigger.FilterExpr); err != nil {
		return nil, huma.Error400BadRequest("filter rejected: " + err.Error())
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := a.checkSource(ctx, scope.ProjectID(), trigger.SourceID); err != nil {
		return nil, err
	}
	if err := a.s.requireTrigger(ctx, req.Target.Kind, trigger.TargetID); err != nil {
		return nil, err
	}
	if err := a.s.validateEventSubscriptionTarget(ctx, trigger.TargetType, trigger.TargetID, scope.ProjectID()); err != nil {
		return nil, err
	}
	if err := a.s.admitSubscription(ctx, scope.ProjectID(), trigger.SourceID); err != nil {
		return nil, err
	}
	details := map[string]any{fieldTargetType: trigger.TargetType, fieldTargetID: trigger.TargetID, fieldEnabled: trigger.Enabled}
	entry := auditEntry{action: domain.AuditActionEventSourceSubscribed, resource: "event_source", id: &trigger.SourceID, details: details}
	err = writeRecorded(ctx, a.s, entry, func(triggers eventTriggerStore) (bool, error) {
		err := triggers.CreateEventSubscription(ctx, trigger)
		details[fieldSubscriptionID] = trigger.ID
		return true, err
	})
	if err != nil {
		return nil, eventTriggerError(err, "failed to create event trigger")
	}
	return &eventTriggerOutput{Body: eventTriggerResponse(trigger)}, nil
}

func (a eventTriggersAPI) remove(ctx context.Context, input *eventTriggerInput) (*struct{}, error) {
	triggers, scope, err := areaRead[eventTriggerStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	trigger, err := triggers.GetEventSubscription(ctx, scope, input.ID) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, eventTriggerError(err, "failed to get event trigger")
	}
	if err := a.s.requireOwnEventSubscription(ctx, trigger); err != nil {
		return nil, err
	}
	entry := auditEntry{action: domain.AuditActionEventSubscriptionDeleted, resource: resourceEventTrigger, id: &input.ID, details: map[string]any{
		fieldSourceID: trigger.SourceID, fieldTargetType: trigger.TargetType, fieldTargetID: trigger.TargetID,
	}}
	err = writeRecorded(ctx, a.s, entry, func(triggers eventTriggerStore) (bool, error) {
		return true, triggers.DeleteEventSubscription(ctx, scope, input.ID)
	})
	if err != nil {
		return nil, eventTriggerError(err, "failed to delete event trigger")
	}
	return noBody[struct{}]()
}

func (a eventTriggersAPI) get(ctx context.Context, input *eventTriggerInput) (*eventTriggerOutput, error) {
	triggers, scope, err := areaRead[eventTriggerStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	trigger, err := triggers.GetEventSubscription(ctx, scope, input.ID) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, eventTriggerError(err, "failed to get event trigger")
	}
	return &eventTriggerOutput{Body: eventTriggerResponse(trigger)}, nil
}

func (a eventTriggersAPI) update(ctx context.Context, input *updateEventTriggerInput) (*eventTriggerOutput, error) {
	triggers, scope, err := areaRead[eventTriggerStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	before, err := triggers.GetEventSubscription(ctx, scope, input.ID) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, eventTriggerError(err, "failed to get event trigger")
	}
	if err := a.s.requireOwnEventSubscription(ctx, before); err != nil {
		return nil, err
	}
	after, err := input.Body.applyTo(*before)
	if err != nil {
		return nil, err
	}
	fields := changedEventTriggerFields(before, after)
	if len(fields) == 0 {
		return &eventTriggerOutput{Body: eventTriggerResponse(before)}, nil
	}
	if err := a.checkChange(ctx, after, fields); err != nil {
		return nil, err
	}
	details := map[string]any{fieldSourceID: before.SourceID, fieldChangedFields: fields}
	if slices.Contains(fields, fieldTarget) {
		details[fieldTargetType], details[fieldTargetID] = after.TargetType, after.TargetID
	}
	entry := auditEntry{action: domain.AuditActionEventSubscriptionUpdated, resource: resourceEventTrigger, id: &input.ID, details: details}
	err = writeRecorded(ctx, a.s, entry, func(triggers eventTriggerStore) (bool, error) {
		// What the caller may do was checked for the trigger as it was read.
		now, err := triggers.LockEventSubscription(ctx, scope, input.ID)
		if err != nil {
			return false, err
		}
		if len(changedEventTriggerFields(before, now)) > 0 {
			return false, errEventTriggerChanged
		}
		after, err = triggers.UpdateEventSubscription(ctx, scope, after)
		return true, err
	})
	if err != nil {
		return nil, eventTriggerError(err, "failed to change event trigger")
	}
	return &eventTriggerOutput{Body: eventTriggerResponse(after)}, nil
}

// checkChange checks the fields that change. A trigger that is only turned off starts nothing, and its target may be
// gone.
func (a eventTriggersAPI) checkChange(ctx context.Context, after *domain.EventSubscription, fields []string) error {
	if !after.Enabled && slices.Equal(fields, []string{fieldEnabled}) {
		return nil
	}
	if !slices.Contains(fields, fieldTarget) {
		return requireLaterStart(ctx, a.s, domain.RunKind(after.TargetType), after.TargetID, eventTriggerTargetMissing)
	}
	if err := a.s.requireTrigger(ctx, domain.RunKind(after.TargetType), after.TargetID); err != nil {
		return err
	}
	return a.s.validateEventSubscriptionTarget(ctx, after.TargetType, after.TargetID, projectIDFromContext(ctx))
}

func (r *UpdateEventTriggerRequest) applyTo(trigger domain.EventSubscription) (*domain.EventSubscription, error) {
	if r.Target != nil {
		if err := r.Target.check(); err != nil {
			return nil, err
		}
		trigger.TargetType, trigger.TargetID = string(r.Target.Kind), r.Target.ID
	}
	if r.Filter != nil {
		trigger.FilterExpr = noJSONNull(*r.Filter)
		if err := eventfilter.Validate(trigger.FilterExpr); err != nil {
			return nil, huma.Error400BadRequest("filter rejected: " + err.Error())
		}
	}
	if r.Enabled != nil {
		trigger.Enabled = *r.Enabled
	}
	return &trigger, nil
}

func changedEventTriggerFields(before, after *domain.EventSubscription) []string {
	var fields []string
	if before.TargetType != after.TargetType || before.TargetID != after.TargetID {
		fields = append(fields, fieldTarget)
	}
	if !sameJSON(before.FilterExpr, after.FilterExpr) {
		fields = append(fields, "filter")
	}
	if before.Enabled != after.Enabled {
		fields = append(fields, fieldEnabled)
	}
	return fields
}

const (
	eventTriggerTargetMissing = "event trigger target not found"
)

// errEventTriggerChanged means another request changed the trigger while this one was checked.
var errEventTriggerChanged = errors.New("the event trigger changed meanwhile")

func eventTriggerError(err error, failed string) error {
	switch {
	case errors.Is(err, store.ErrEventSubscriptionNotFound):
		return huma.Error404NotFound("event trigger not found")
	case errors.Is(err, store.ErrEventSubscriptionTarget):
		return huma.Error404NotFound(eventTriggerTargetMissing)
	case errors.Is(err, store.ErrEventSubscriptionDuplicate):
		return huma.Error409Conflict(store.ErrEventSubscriptionDuplicate.Error())
	case errors.Is(err, errEventTriggerChanged):
		return huma.Error409Conflict(errEventTriggerChanged.Error() + "; read it and send the change again")
	default:
		return internalError(failed, err)
	}
}
