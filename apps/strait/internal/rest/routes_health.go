package rest

import "net/http"

func (s *Server) registerHealth(t *Table) {
	Add(t, Op[struct{}, HealthOutput]{
		ID: "health-check", Method: http.MethodGet, Path: "/health",
		Summary: "Health check", Tag: tagHealth,
		Description: "Returns the service health status, the version of the API and the oldest Strait CLI that works with this server.",
		Plane:       PlanePublic, Permission: NoPermission("Anyone may ask."),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAny},
		Serve:  s.handleHealth,
	})

	Add(t, Op[struct{}, HealthCheckOutput]{
		ID: "health-ready", Method: http.MethodGet, Path: "/health/ready",
		Summary: "Readiness check", Tag: tagHealth,
		Description: "Returns 200 when the service is ready to accept traffic.",
		Plane:       PlanePublic, Permission: NoPermission("Anyone may ask."),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAny},
		Serve:  s.handleHealthReady,
	})
}

// HealthCheckOutput is the answer of both health routes in the OpenAPI document.
type HealthCheckOutput struct {
	Body struct {
		Status string `json:"status" example:"ok" doc:"Service health status"`
	}
}

// HealthOutput is the answer of GET /health in the OpenAPI document.
type HealthOutput struct {
	Body struct {
		Status        string `json:"status" example:"ok" doc:"Service health status"`
		Version       string `json:"version" doc:"The build of the server"`
		Timestamp     string `json:"timestamp" doc:"The time of the answer, RFC 3339 in UTC"`
		APIVersion    string `json:"api_version" example:"2.0.0" doc:"The version of the HTTP API, major.minor.patch. A client that knows another major version does not know this API."`
		MinCLIVersion string `json:"min_cli_version" example:"0.2.0" doc:"The oldest Strait CLI that works with this server, major.minor.patch"`
	}
}
