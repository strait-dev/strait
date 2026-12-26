package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerExport(t *Table) {
	Add(t, Op[ExportJobsInput, ExportJobsOutput]{
		ID: "export-jobs", Method: http.MethodGet, Path: "/v2/jobs/export",
		Summary: "Export jobs", Tag: tagExport,
		Description: "Streams all job definitions for the current project as JSON or NDJSON.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeJSON, mediaTypeNDJSON},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle:  s.handleExportJobs,
	})

	Add(t, Op[ExportRunsInput, ExportRunsOutput]{
		ID: "export-runs", Method: http.MethodGet, Path: "/v2/runs/export",
		Summary: "Export runs", Tag: tagExport,
		Description: "Streams run history for the current project within a time window as JSON, NDJSON, or CSV.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeJSON, mediaTypeNDJSON, mediaTypeCSV},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle:  s.handleExportRuns,
	})

	Add(t, Op[ExportPipelinesInput, ExportPipelinesOutput]{
		ID: "export-pipelines", Method: http.MethodGet, Path: "/v2/pipelines/export",
		Summary: "Export pipelines", Tag: tagExport,
		Description: "Streams all pipeline definitions for the current project as JSON or NDJSON.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionPipelinesRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeJSON, mediaTypeNDJSON},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError},
		Handle:  s.handleExportPipelines,
	})
}
