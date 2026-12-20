package rest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

// A deprecated route says since when and until when, is marked in the document, and still works. One that goes before
// the promised time stops the server at start.
func TestREST129_DeprecatedRouteSaysSo(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{Config: &config.Config{InternalSecret: "test-secret-value"}, Store: &APIStoreMock{}, Queue: &mockQueue{}})
	closeOnCleanup(t, srv)
	since := time.Date(2027, time.March, 1, 0, 0, 0, 0, time.UTC)
	area := func(until time.Time) func(*Table) {
		return func(table *Table) {
			Add(table, Op[struct{}, struct{}]{
				ID: "get-thing", Method: http.MethodGet, Path: "/v2/things", Summary: "Get a thing", Tag: tagJobs,
				Plane: PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
				Status: http.StatusOK, Errors: []ErrorCode{CodeBadRequest},
				Deprecated: &Deprecation{Since: since, Until: until},
				Handle:     func(context.Context, *struct{}) (*struct{}, error) { return noBody[struct{}]() },
			})
		}
	}
	table := srv.tableOf(area(since.AddDate(1, 0, 0)))
	require.Len(t, table.ops, 1)
	assert.True(t, table.ops[0].openAPI().Deprecated)

	w := httptest.NewRecorder()
	table.ops[0].deprecated.step().Wrap(table.ops[0].handler).ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/things", nil))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "@1803859200", w.Header().Get("Deprecation"))
	assert.Equal(t, "Wed, 01 Mar 2028 00:00:00 GMT", w.Header().Get("Sunset"))

	defer func() { assert.Contains(t, fmt.Sprint(recover()), "deprecated for less than 12 months") }()
	srv.tableOf(area(since.AddDate(0, 11, 0)))
}
