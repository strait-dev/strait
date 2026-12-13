package api

import (
	"maps"
	"reflect"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

// RunListResponse is one page of a run list.
type RunListResponse struct {
	Data       RunSummaries `json:"data"`
	NextCursor *string      `json:"next_cursor,omitempty"`
	HasMore    bool         `json:"has_more"`
}

// RunSummaries are the runs of a list. A summary is a run without payload, result and
// execution_trace, which only GET /v1/runs/{runID} returns. The list queries do not read
// those columns, so the fields are empty and left out of the JSON.
type RunSummaries []domain.JobRun

// Schema documents the items as runs without the fields a list leaves out.
func (RunSummaries) Schema(r huma.Registry) *huma.Schema {
	run := r.Schema(reflect.TypeFor[domain.JobRun](), false, "JobRun")
	summary := *run
	summary.Properties = maps.Clone(run.Properties)
	for _, field := range []string{"$schema", "payload", "result", "execution_trace"} {
		delete(summary.Properties, field)
	}
	return &huma.Schema{Type: huma.TypeArray, Items: &summary}
}

// runListPage is paginatedResult for runs fetched with limit+1.
func runListPage(runs []domain.JobRun, limit int) RunListResponse {
	page := RunListResponse{Data: runs}
	if len(runs) > limit {
		last := runs[limit-1]
		page = RunListResponse{Data: runs[:limit], NextCursor: new(rowCursor(last.CreatedAt, last.ID)), HasMore: true}
	}
	return page
}
