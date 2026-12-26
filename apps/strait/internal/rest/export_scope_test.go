package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestBUN018_ExportReadsOnlyTheCallerProject proves the export routes pass the
// authenticated project, never one named in the query string or a header, to
// the store.
//
//nolint:tparallel // the cases share the list of projects the store was asked for.
func TestBUN018_ExportReadsOnlyTheCallerProject(t *testing.T) {
	t.Parallel()

	var (
		mu   sync.Mutex
		seen []string
	)
	record := func(projectID string) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, projectID)
	}
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID: "key-a", ProjectID: "proj-a",
				Scopes: []string{domain.PermissionJobsRead, domain.PermissionPipelinesRead, domain.PermissionRunsRead, domain.PermissionJobsWrite},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
		StreamJobsFunc: func(_ context.Context, projectID string, fn func(*domain.Job) error) error {
			record(projectID)
			return fn(&domain.Job{ID: "j", ProjectID: projectID})
		},
		StreamPipelinesFunc: func(_ context.Context, projectID string, fn func(*domain.Pipeline) error) error {
			record(projectID)
			return fn(&domain.Pipeline{ID: "w", ProjectID: projectID})
		},
		StreamRunsFunc: func(_ context.Context, projectID string, _, _ time.Time, fn func(*domain.JobRun) error) error {
			record(projectID)
			return fn(&domain.JobRun{ID: "r", ProjectID: projectID})
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	from := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	to := time.Now().UTC().Format(time.RFC3339)
	//nolint:paralleltest // the cases share the list of projects the store was asked for.
	for _, path := range []string{
		"/v2/jobs/export?project_id=proj-b",
		"/v2/pipelines/export?project_id=proj-b",
		"/v2/runs/export?project_id=proj-b&from=" + from + "&to=" + to,
	} {
		t.Run("BUN-018 "+path[:20], func(t *testing.T) {
			mu.Lock()
			seen = nil
			mu.Unlock()

			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
			r.Header.Set("Authorization", "Bearer strait_testkey123")
			r.Header.Set("X-Project-Id", "proj-b")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, []string{"proj-a"}, seen, "the store is asked for the key's project only")
			assert.NotContains(t, w.Body.String(), "proj-b")
		})
	}
}
