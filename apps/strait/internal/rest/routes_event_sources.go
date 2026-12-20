package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerEventSources(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/event-sources"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/event-sources/{event_source_id}"})

	Add(t, Op[ListEventSourcesInput, ListEventSourcesOutput]{
		ID: "list-event-sources", Method: http.MethodGet, Path: "/v2/event-sources",
		Summary: "List event sources", Tag: tagEventSources,
		Description: "Returns all event sources configured in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListEventSources,
	})

	Add(t, Op[CreateEventSourceInput, CreateEventSourceOutput]{
		ID: "create-event-source", Method: http.MethodPost, Path: "/v2/event-sources",
		Summary: "Create an event source", Tag: tagEventSources,
		Description: "Creates a new event source for receiving external events.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateEventSource,
	})

	Add(t, Op[GetEventSourceInput, GetEventSourceOutput]{
		ID: "get-event-source", Method: http.MethodGet, Path: "/v2/event-sources/{event_source_id}",
		Summary: "Get an event source", Tag: tagEventSources,
		Description: "Returns details of a specific event source.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetEventSource,
	})

	Add(t, Op[UpdateEventSourceInput, GetEventSourceOutput]{
		ID: "update-event-source", Method: http.MethodPatch, Path: "/v2/event-sources/{event_source_id}",
		Summary: "Update an event source", Tag: tagEventSources,
		Description: "Updates an existing event source's configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateEventSource,
	})

	Add(t, Op[DeleteEventSourceInput, struct{}]{
		ID: "delete-event-source", Method: http.MethodDelete, Path: "/v2/event-sources/{event_source_id}",
		Summary: "Delete an event source", Tag: tagEventSources,
		Description: "Permanently deletes an event source and its subscriptions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteEventSource,
	})
}
