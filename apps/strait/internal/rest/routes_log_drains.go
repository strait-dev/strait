package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerLogDrains(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/log-drains", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/log-drains/{log_drain_id}"})

	Add(t, Op[ListLogDrainsInput, ListLogDrainsOutput]{
		ID: "list-log-drains", Method: http.MethodGet, Path: "/v2/log-drains",
		Summary: "List log drains", Tag: tagLogDrains,
		Description: "Returns all log drains configured in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionLogDrainsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListLogDrains,
	})

	Add(t, Op[CreateLogDrainInput, CreateLogDrainOutput]{
		ID: "create-log-drain", Method: http.MethodPost, Path: "/v2/log-drains",
		Summary: "Create a log drain", Tag: tagLogDrains,
		Description: "Creates a new log drain to forward job execution logs to an external destination. Each line carries the event that ended its run: its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today. Requires a project-wide API key; a key bound to one environment is refused with 403.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionLogDrainsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateLogDrain,
	})

	Add(t, Op[GetLogDrainInput, GetLogDrainOutput]{
		ID: "get-log-drain", Method: http.MethodGet, Path: "/v2/log-drains/{log_drain_id}",
		Summary: "Get a log drain", Tag: tagLogDrains,
		Description: "Returns details of a specific log drain.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionLogDrainsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetLogDrain,
	})

	Add(t, Op[UpdateLogDrainInput, UpdateLogDrainOutput]{
		ID: "update-log-drain", Method: http.MethodPatch, Path: "/v2/log-drains/{log_drain_id}",
		Summary: "Update a log drain", Tag: tagLogDrains,
		Description: "Updates an existing log drain's configuration. Requires a project-wide API key.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionLogDrainsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateLogDrain,
	})

	Add(t, Op[DeleteLogDrainInput, struct{}]{
		ID: "delete-log-drain", Method: http.MethodDelete, Path: "/v2/log-drains/{log_drain_id}",
		Summary: "Delete a log drain", Tag: tagLogDrains,
		Description: "Permanently deletes a log drain. Requires a project-wide API key.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionLogDrainsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteLogDrain,
	})
}
