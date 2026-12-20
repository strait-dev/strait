package rest

import "net/http"

func (s *Server) registerHealth(t *Table) {
	Add(t, Op[struct{}, HealthCheckOutput]{
		ID: "health-check", Method: http.MethodGet, Path: "/health",
		Summary: "Health check", Tag: tagHealth,
		Description: "Returns the service health status.",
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
