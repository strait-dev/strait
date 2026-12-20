package rest

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

// An entry that leaves out its plane, permission, status or errors stops the server at its start.
func TestREST575_IncompleteOperationStopsTheServer(t *testing.T) {
	t.Parallel()
	type input struct {
		JobID string `path:"jobID"`
	}
	good := func() Op[input, struct{}] {
		return Op[input, struct{}]{
			ID: "get-thing", Method: http.MethodGet, Path: "/v2/things/{job_id}", Summary: "Get a thing", Tag: tagJobs,
			Plane: PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
			Status: http.StatusOK, Errors: []ErrorCode{CodeBadRequest},
			Serve: func(http.ResponseWriter, *http.Request) {},
		}
	}
	srv := NewServer(ServerDeps{Config: &config.Config{}, Store: &APIStoreMock{}, Queue: &mockQueue{}})
	closeOnCleanup(t, srv)
	add := func(change func(*Op[input, struct{}])) func(*Table) {
		op := good()
		change(&op)
		return func(table *Table) { Add(table, op) }
	}
	same := func(*Op[input, struct{}]) {}
	require.NotPanics(t, func() { srv.tableOf(add(same)) })

	for name, tc := range map[string]struct {
		areas []func(*Table)
		want  string
	}{
		"no id":          {[]func(*Table){add(func(op *Op[input, struct{}]) { op.ID = "" })}, "no id, summary or tag"},
		"no method":      {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Method = "" })}, "no method or path"},
		"no plane":       {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Plane = 0 })}, "no plane"},
		"unknown plane":  {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Plane = PlaneWorkflowCall + 1 })}, "no plane"},
		"no permission":  {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Permission = Permission{} })}, "no permission"},
		"no reason":      {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Permission = NoPermission("") })}, "no permission"},
		"no status":      {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Status = 0 })}, "no status"},
		"status of 400":  {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Status = http.StatusBadRequest })}, "no status"},
		"no errors":      {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Errors = nil })}, "no errors"},
		"unknown error":  {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Errors = []ErrorCode{CodeBadRequest, 0} })}, "unknown error code"},
		"id without 400": {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Errors = []ErrorCode{CodeNotFound} })}, "an id in the path"},
		"no handler":     {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Serve = nil })}, "one of Handle and Serve"},
		"two handlers": {[]func(*Table){add(func(op *Op[input, struct{}]) {
			op.Handle = noInput[input]
		})}, "one of Handle and Serve"},
		"outside its plane": {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Path = "/v2/sdk/things" })}, "not under the plane customer"},
		"permission of another plane": {[]func(*Table){add(func(op *Op[input, struct{}]) {
			op.Plane = PlaneDownload
		})}, "not the one its plane checks"},
		"stream without a section": {[]func(*Table){add(func(op *Op[input, struct{}]) { op.Plane = PlaneStream })}, "not under the plane stream"},
		"twice":                    {[]func(*Table){add(same), add(same)}, "has two entries"},
		"permission of the section": {[]func(*Table){add(same), func(table *Table) {
			table.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/things", Permission: Needs(domain.PermissionAll)})
		}}, "the section /v2/things checks"},
		"section twice": {[]func(*Table){add(same), func(table *Table) {
			table.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/things"})
			table.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/things"})
		}}, "added twice"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() { assert.Contains(t, fmt.Sprint(recover()), tc.want) }()
			srv.tableOf(tc.areas...)
		})
	}
}

func noInput[I any](context.Context, *I) (*struct{}, error) { return noBody[struct{}]() }
