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

// An internal caller with no project may name runs of several. Each project's runs are canceled
// under that project's scope, so no write reaches a run outside the project it names.
func TestDB008_BulkCancelByInternalCallerScopesEachProject(t *testing.T) {
	t.Parallel()

	written := map[string][]string{}
	audits := &auditCapture{}
	ms := &APIStoreMock{
		GetRunsByIDsFunc: func(context.Context, []string) (map[string]*domain.JobRun, error) {
			return map[string]*domain.JobRun{
				"run-a": {ID: "run-a", ProjectID: "proj-a", Status: domain.RunStateQueued},
				"run-b": {ID: "run-b", ProjectID: "proj-b", Status: domain.RunStateQueued},
				"run-c": {ID: "run-c", ProjectID: "proj-a", Status: domain.RunStateQueued},
			}, nil
		},
		BulkCancelRunsScopedFunc: func(_ context.Context, scope store.TenantScope, ids []string, _ time.Time, _ string) ([]store.BulkCancelResult, error) {
			written[scope.ProjectID()] = ids
			results := make([]store.BulkCancelResult, 0, len(ids))
			for _, id := range ids {
				results = append(results, store.BulkCancelResult{ID: id, Canceled: true})
			}
			return results, nil
		},
		AppendAuditEventsFunc: perAuditEvent(audits.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	body := `{"run_ids":["run-a","run-b","run-gone","run-c"]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/bulk-cancel", body))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, map[string][]string{"proj-a": {"run-a", "run-c"}, "proj-b": {"run-b"}}, written)
	assert.Contains(t, w.Body.String(), `"canceled":3`)
	events := audits.findByAction(domain.AuditActionRunBulkCancelled)
	require.Len(t, events, 2)
	projects := map[string]bool{}
	for _, event := range events {
		projects[event.ProjectID] = true
	}
	assert.Equal(t, map[string]bool{"proj-a": true, "proj-b": true}, projects)
}

// A caller with a project reads and cancels only under that project's scope.
func TestDB008_BulkCancelByProjectCallerReadsInItsScope(t *testing.T) {
	t.Parallel()

	var read, wrote string
	ms := &APIStoreMock{
		GetRunsByIDsScopedFunc: func(_ context.Context, scope store.TenantScope, _ []string) (map[string]*domain.JobRun, error) {
			read = scope.ProjectID()
			return map[string]*domain.JobRun{"run-a": {ID: "run-a", ProjectID: "proj-a", Status: domain.RunStateQueued}}, nil
		},
		BulkCancelRunsScopedFunc: func(_ context.Context, scope store.TenantScope, _ []string, _ time.Time, _ string) ([]store.BulkCancelResult, error) {
			wrote = scope.ProjectID()
			return []store.BulkCancelResult{{ID: "run-a", Canceled: true}}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/runs/bulk-cancel", `{"run_ids":["run-a","run-other"]}`, "proj-a"))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, "proj-a", read)
	assert.Equal(t, "proj-a", wrote)
	assert.Empty(t, ms.GetRunsByIDsCalls(), "a project caller never reads runs by id alone")
}
