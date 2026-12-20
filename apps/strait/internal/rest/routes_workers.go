package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerWorkers(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/workers"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/workers/{worker_id}"})

	Add(t, Op[ListWorkersInput, ListWorkersOutput]{
		ID: "list-workers", Method: http.MethodGet, Path: "/v2/workers",
		Summary: "List workers", Tag: tagWorkers,
		Description: "Returns a paginated list of connected and recently-seen workers for the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWorkersRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle: s.handleListWorkers,
	})

	Add(t, Op[GetWorkerInput, GetWorkerOutput]{
		ID: "get-worker", Method: http.MethodGet, Path: "/v2/workers/{worker_id}",
		Summary: "Get a worker", Tag: tagWorkers,
		Description: "Returns details of a specific worker. Returns 404 for workers in other projects to avoid existence leaks.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWorkersRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetWorker,
	})

	Add(t, Op[DeleteWorkerInput, DeleteWorkerOutput]{
		ID: "disconnect-worker", Method: http.MethodPost, Path: "/v2/workers/{worker_id}/disconnect",
		Summary: "Force-disconnect a worker", Tag: tagWorkers,
		Description: "Publishes a disconnect signal to the owning replica and waits for worker-plane acknowledgement. Returns 503 with Retry-After if the disconnect is still pending. Returns 404 for workers in other projects.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWorkersWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeNotFound, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleDeleteWorker,
	})

	Add(t, Op[ListWorkerTasksInput, ListWorkerTasksOutput]{
		ID: "list-worker-tasks", Method: http.MethodGet, Path: "/v2/workers/{worker_id}/tasks",
		Summary: "List worker tasks", Tag: tagWorkers,
		Description: "Returns a paginated list of run tasks assigned to a specific worker.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWorkersRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListWorkerTasks,
	})
}
