package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A run that finished before the bulk cancel reached it is skipped, and so are its children: a single
// cancel of the same run leaves them alone.
func TestHandleBulkCancelRuns_LeavesTheChildrenOfARunItDidNotCancel(t *testing.T) {
	t.Parallel()

	status := domain.RunStateRunning
	read := func(_ context.Context, ids []string) (map[string]*domain.JobRun, error) {
		runs := make(map[string]*domain.JobRun, len(ids))
		for _, id := range ids {
			runs[id] = &domain.JobRun{ID: id, ProjectID: "proj-1", JobID: "job-1", Status: status}
		}
		return runs, nil
	}
	var parents []string
	ms := &APIStoreMock{
		GetRunsByIDsFunc: read,
		GetRunsByIDsScopedFunc: func(ctx context.Context, _ store.TenantScope, ids []string) (map[string]*domain.JobRun, error) {
			return read(ctx, ids)
		},
		BulkCancelRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) ([]store.BulkCancelResult, error) {
			status = domain.RunStateCompleted
			return nil, nil
		},
		CancelDescendantsOfRunsScopedFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ time.Time, _ string) (store.CanceledDescendants, error) {
			parents = append(parents, ids...)
			return store.CanceledDescendants{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v1/runs/bulk-cancel", `{"run_ids":["run-1"]}`, "proj-1"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), `"skipped":1`)
	assert.Empty(t, parents, "the children of a run that completed were canceled")
}
