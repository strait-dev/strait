// NOTE: This file contains Huma operation registrations for non-TypedHandler
// routes only (health checks, SSE streams). All TypedHandler operations are
// registered via registerAllTypedOps in huma_registry.go.
package api

import (
	"context"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

// registerHumaOperations registers Huma operations for raw (non-TypedHandler)
// routes. TypedHandler operations are registered separately in huma_registry.go.
func (s *Server) registerHumaOperations(api huma.API) {
	s.registerHealthOps(api)
	s.registerStreamOps(api)
	registerValueOps(api)
	registerRunValueOps(api)
	registerWorkflowStepOps(api)
	registerWorkflowReplayOps(api, s)
	registerWorkflowRunControlOps(api, s)
}

type uploadValueOutput struct{ Body domain.ValueRef }

type readValueOutput struct {
	SHA256 string `header:"Strait-Value-Sha256" doc:"Lowercase hex SHA-256 of the value"`
	Body   []byte `contentType:"application/octet-stream"`
}

// registerValueOps documents the routes that stream the bytes of a large payload or result.
func registerValueOps(api huma.API) {
	const uploadPath, readPath = "/sdk/v1/runs/{runID}/values", "/sdk/v1/runs/{runID}/values/{valueID}"
	huma.Register(api, huma.Operation{
		OperationID: "sdk-upload-value", Method: http.MethodPost, Path: uploadPath,
		Summary:       "Upload a large value",
		Description:   "Stores the body, up to 10 MB, as a value of the run and returns a reference to it. The run can then end with the reference as its result or give it to a child run as its payload. A value nothing refers to is deleted after a day. Content-Length is required. One run uploads at most 200 values and 500 MB.",
		Tags:          []string{tagSDK},
		Security:      []map[string][]string{{securitySchemeBearer: {}}},
		DefaultStatus: http.StatusCreated,
		Errors:        errorsOfPath(uploadPath, []int{400, 401, 403, 404, 409, 410, 411, 413, 422, 500, 501, 503}),
	}, func(_ context.Context, _ *struct {
		RunID  string `path:"runID" doc:"Run ID"`
		SHA256 string `header:"Strait-Value-Sha256" required:"true" doc:"Lowercase hex SHA-256 of the body"`
		Body   []byte `contentType:"application/octet-stream"`
	},
	) (*uploadValueOutput, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})

	huma.Register(api, huma.Operation{
		OperationID: "sdk-read-value", Method: http.MethodGet, Path: readPath,
		Summary:     "Read a large value",
		Description: "Streams a value the run uploaded or refers to, such as its payload. The id is the last part of the key of the reference. A response shorter than its Content-Length failed the check of its hash.",
		Tags:        []string{tagSDK},
		Security:    []map[string][]string{{securitySchemeBearer: {}}},
		Errors:      errorsOfPath(readPath, []int{401, 403, 404, 409, 410, 500, 501, 503}),
	}, func(_ context.Context, _ *struct {
		RunID   string `path:"runID" doc:"Run ID"`
		ValueID string `path:"valueID" doc:"Value ID"`
	},
	) (*readValueOutput, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})
}

type downloadRunValueOutput struct {
	Disposition string `header:"Content-Disposition" doc:"attachment, with a file name"`
	SHA256      string `header:"Strait-Value-Sha256" doc:"Lowercase hex SHA-256 of a value kept in object storage"`
	Body        []byte `contentType:"application/octet-stream"`
}

// registerRunValueOps documents the downloads of the payload and the result of a run.
func registerRunValueOps(api huma.API) {
	for _, name := range []string{"payload", "result"} {
		path := "/v1/runs/{runID}/" + name
		huma.Register(api, huma.Operation{
			OperationID: "download-run-" + name, Method: http.MethodGet, Path: path,
			Summary:     "Download the " + name + " of a run",
			Description: "Streams the " + name + " of a run as a file, both one that is in the run and one that is kept in object storage, where the run holds " + name + "_ref. It needs runs:read, as the run does. A response shorter than its Content-Length failed the check of its hash.",
			Tags:        []string{tagRuns},
			Security:    []map[string][]string{{securitySchemeBearer: {}}},
			Errors:      errorsOfPath(path, []int{401, 403, 404, 429, 500, 501, 503}),
		}, func(_ context.Context, _ *struct {
			RunID string `path:"runID" doc:"Run ID" example:"run_01HX8BQNP4"`
		},
		) (*downloadRunValueOutput, error) {
			return nil, nil //nolint:nilnil // doc-only stub
		})
	}
}

// registerHealthOps registers health check operations.

type HealthCheckOutput struct {
	Body struct {
		Status string `json:"status" example:"ok" doc:"Service health status"`
	}
}

func (s *Server) registerHealthOps(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "health-check",
		Method:      http.MethodGet,
		Path:        "/health",
		Summary:     "Health check",
		Description: "Returns the service health status.",
		Tags:        []string{"Health"},
	}, func(_ context.Context, _ *struct{}) (*HealthCheckOutput, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})

	huma.Register(api, huma.Operation{
		OperationID: "health-ready",
		Method:      http.MethodGet,
		Path:        "/health/ready",
		Summary:     "Readiness check",
		Description: "Returns 200 when the service is ready to accept traffic.",
		Tags:        []string{"Health"},
	}, func(_ context.Context, _ *struct{}) (*HealthCheckOutput, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})
}

// registerStreamOps registers SSE stream and raw handler operations that
// cannot use RegisterTypedOp because they are not TypedHandler routes.
func (s *Server) registerStreamOps(api huma.API) {
	registerStreamDoc[struct {
		EventKey string `path:"eventKey" doc:"Event key" example:"order.completed.12345"`
	}](api, huma.Operation{
		OperationID: "stream-event-trigger",
		Path:        "/v1/events/{eventKey}/stream",
		Summary:     "Stream event trigger updates",
		Description: "Opens an SSE stream for real-time updates on an event trigger.",
		Tags:        []string{tagEvents},
		Errors:      []int{401, 404, 500},
	})

	registerStreamDoc[struct {
		RunID string `path:"runID" doc:"Run ID" example:"run_01HX8BQNP4"`
	}](api, huma.Operation{
		OperationID: "stream-run",
		Path:        "/v1/runs/{runID}/stream",
		Summary:     "Stream run updates",
		Description: "Opens an SSE stream for real-time updates on a run's execution. A status_change message carries its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today.",
		Tags:        []string{tagRuns},
		Errors:      []int{401, 404, 500},
	})

	registerStreamDoc[struct {
		RunID string `path:"runID" doc:"Run ID" example:"run_01HX8BQNP4"`
	}](api, huma.Operation{
		OperationID: "stream-run-logs",
		Path:        "/v1/runs/{runID}/stream/logs",
		Summary:     "Stream run logs",
		Description: "Opens an SSE stream of the log lines a worker sends for a run. Each line is an event named log whose data holds run_id, level, message and timestamp_unix_ms. Lines are forwarded as they arrive and are not replayed. A run in http execution mode sends none.",
		Tags:        []string{tagRuns},
		Errors:      []int{401, 404, 500, 503},
	})

	// The operation ID keeps its first name, which generated clients use.
	registerStreamDoc[struct {
		RunID string `path:"runID" doc:"Run ID" example:"run_01HX8BQNP4"`
	}](api, huma.Operation{
		OperationID: "get-run-chunk-stream",
		Path:        "/v1/runs/{runID}/stream/chunks",
		Summary:     "Stream run chunks",
		Description: "Opens an SSE stream of the output chunks published for a run. Chunks are forwarded as they are published and are not stored or replayed. A run in a terminal state answers 410.",
		Tags:        []string{tagRuns},
		Errors:      []int{401, 404, 410, 500, 503},
	})

	registerStreamDoc[struct {
		ProjectID string `path:"projectID" doc:"Project ID" example:"proj_01HX8BQNP4"`
	}](api, huma.Operation{
		OperationID: "stream-project-activity",
		Path:        "/v1/projects/{projectID}/activity/stream",
		Summary:     "Stream project activity",
		Description: "Opens an SSE stream for real-time updates on all project activity including job runs, pipeline runs, and event triggers. Each update carries its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today.",
		Tags:        []string{tagProjects},
		Errors:      []int{400, 401, 500, 503},
	})
}

// registerStreamDoc documents an SSE route, which the router serves itself. I
// names the path parameters.
func registerStreamDoc[I any](api huma.API, op huma.Operation) {
	op.Method = http.MethodGet
	op.Errors = errorsOfPath(op.Path, op.Errors)
	op.Security = []map[string][]string{{securitySchemeBearer: {}}}
	huma.Register(api, op, func(_ context.Context, _ *I) (*struct{}, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})
}
