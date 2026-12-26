package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A body names its project only to be checked: without one, the project is that of the caller.
func TestProjectOfABody_IsTheProjectOfTheCaller(t *testing.T) {
	t.Parallel()
	var created []string
	ms := &APIStoreMock{CreateJobGroupFunc: func(_ context.Context, scope store.ProjectScope, group *domain.JobGroup) error {
		created = append(created, scope.ProjectID(), group.ProjectID)
		return nil
	}}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	do := func(r *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, r)
		return rec
	}

	rec := do(authedProjectRequest(http.MethodPost, "/v2/job-groups", `{"name":"a","slug":"a"}`, "proj-1"))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.Equal(t, []string{"proj-1", "proj-1"}, created)

	rec = do(authedProjectRequest(http.MethodPost, "/v2/job-groups", `{"name":"a","slug":"a","project_id":"proj-2"}`, "proj-1"))
	assert.Equal(t, http.StatusNotFound, rec.Code, "a body cannot name another project")
	assert.Len(t, created, 2)

	rec = do(authedProjectRequest(http.MethodPost, "/v2/job-groups", `{"name":"a","slug":"a"}`, ""))
	assert.Equal(t, http.StatusUnprocessableEntity, rec.Code, "a caller with no project names one")
	assert.Len(t, created, 2)
}
