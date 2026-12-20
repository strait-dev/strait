package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// storedEventStore is what the routes that read events need of the store.
type storedEventStore interface {
	ListStoredEvents(ctx context.Context, scope store.TenantScope, filter store.StoredEventFilter) ([]domain.StoredEvent, error)
	GetStoredEvent(ctx context.Context, scope store.TenantScope, eventID string) (*domain.StoredEvent, error)
}

var _ storedEventStore = (*store.Queries)(nil)

// eventsAPI reads the events that came in. What waits for one is a wait, at /v2/waits.
type eventsAPI struct{ s *Server }

func (a eventsAPI) register(t *Table) {
	Add(t, Op[listEventsInput, listEventsOutput]{
		ID: "list-events", Method: http.MethodGet, Path: pathEvents,
		Summary: "List events", Tag: tagEvents,
		Description: "Returns the events that came in, newest first, with what each did for its targets. The read of one event has its payload and the waits that it ended. An API key bound to one environment sees the events that reach that environment.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.list,
	})

	Add(t, Op[getEventInput, getEventOutput]{
		ID: "get-event", Method: http.MethodGet, Path: "/v2/events/{event_id}",
		Summary: "Get an event", Tag: tagEvents,
		Description: "Returns an event with its payload, what it did for each of its targets, and the waits that it ended, at most 100 of them.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.get,
	})
}

// EventResponse is an event that came in.
type EventResponse struct {
	ID            string         `json:"id"`
	EventSourceID string         `json:"event_source_id,omitempty" doc:"Absent for an event that was sent to a key alone."`
	Key           string         `json:"key,omitempty" doc:"The key of the waits that the event is for."`
	DedupeKey     string         `json:"dedupe_key,omitempty"`
	EnvironmentID string         `json:"environment_id,omitempty" doc:"The environment of the sender. Absent for a sender of the whole project."`
	SentBy        string         `json:"sent_by,omitempty"`
	ReceivedAt    time.Time      `json:"received_at"`
	DeliveredAt   *time.Time     `json:"delivered_at" doc:"When every wait that was open on the key had been looked at. Null until then, and for an event with no key."`
	Outcomes      []EventOutcome `json:"outcomes"`
}

// EventOutcome is what an event did for one target, or for the waits on its key.
type EventOutcome struct {
	EventTriggerID string                    `json:"event_trigger_id,omitempty"`
	Target         *Target                   `json:"target,omitempty" doc:"Absent for the outcome of the waits on the key."`
	Result         domain.InboundEventResult `json:"result" enum:"started,sent,rejected,failed"`
	Reason         string                    `json:"reason,omitempty"`
	RunID          string                    `json:"run_id,omitempty"`
}

// EventDetail is an event with what only the read of one has.
type EventDetail struct {
	EventResponse

	Payload        json.RawMessage `json:"payload,omitempty"`
	EndedWaits     []EventWait     `json:"ended_waits"`
	MoreEndedWaits bool            `json:"more_ended_waits" doc:"True when the event ended more waits than ended_waits has."`
}

// EventWait is a wait that an event ended.
type EventWait struct {
	WaitID string `json:"wait_id"`
	RunID  string `json:"run_id"`
}

type listEventsInput struct {
	SourceID string `query:"event_source_id" doc:"Only the events of one event source"`
	Key      string `query:"key" doc:"Only the events sent to one key"`
	From     string `query:"from" doc:"Only the events received at this time or later (RFC 3339)"`
	To       string `query:"to" doc:"Only the events received before this time (RFC 3339)"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

type listEventsOutput struct{ Body Page[*EventResponse] }

type getEventInput struct {
	ID string `path:"event_id"`
}

type getEventOutput struct{ Body *EventDetail }

func eventResponse(e *domain.StoredEvent) *EventResponse {
	shown := &EventResponse{
		ID: e.ID, EventSourceID: e.SourceID,
		Key: e.EventKey, DedupeKey: e.DedupeKey, EnvironmentID: e.EnvironmentID,
		SentBy: e.SentBy, ReceivedAt: e.ReceivedAt, DeliveredAt: e.DeliveredAt, Outcomes: eventOutcomes(e.Outcomes),
	}
	return shown
}

// eventOutcomes are what an event did, as a read of the event and the answer to its send show it.
func eventOutcomes(outcomes []domain.InboundEventOutcome) []EventOutcome {
	shown := make([]EventOutcome, len(outcomes))
	for i, o := range outcomes {
		shown[i] = EventOutcome{EventTriggerID: o.SubscriptionID, Result: o.Result, Reason: o.Reason, RunID: o.RunID}
		if o.TargetID != "" {
			shown[i].Target = new(targetOf(o.TargetType, o.TargetID))
		}
	}
	return shown
}

func (a eventsAPI) list(ctx context.Context, input *listEventsInput) (*listEventsOutput, error) {
	events, scope, err := areaRead[storedEventStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	filter := store.StoredEventFilter{SourceID: input.SourceID, EventKey: input.Key, Limit: limit + 1, Cursor: cursor}
	if filter.From, err = timeFilter("from", input.From); err != nil {
		return nil, err
	}
	if filter.To, err = timeFilter("to", input.To); err != nil {
		return nil, err
	}
	page, err := events.ListStoredEvents(ctx, scope, filter) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, internalError("failed to list events", err)
	}
	return &listEventsOutput{Body: pageOf(page, limit, eventResponse, func(e *domain.StoredEvent) string {
		return rowCursor(e.ReceivedAt, e.ID)
	})}, nil
}

func (a eventsAPI) get(ctx context.Context, input *getEventInput) (*getEventOutput, error) {
	events, scope, err := areaRead[storedEventStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	event, err := events.GetStoredEvent(ctx, scope, input.ID) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if errors.Is(err, store.ErrInboundEventNotFound) {
		return nil, huma.Error404NotFound("event not found")
	}
	if err != nil {
		return nil, internalError("failed to get event", err)
	}
	shown := &EventDetail{
		EventResponse: *eventResponse(event), Payload: event.Payload,
		EndedWaits: make([]EventWait, len(event.EndedWaits)), MoreEndedWaits: event.MoreEndedWaits,
	}
	for i, w := range event.EndedWaits {
		shown.EndedWaits[i] = EventWait{WaitID: w.WaitID, RunID: w.RunID}
	}
	return &getEventOutput{Body: shown}, nil
}
