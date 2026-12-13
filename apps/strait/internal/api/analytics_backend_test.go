package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A server with no analytics backend says so on every analytics route instead
// of reaching through a nil store. The routes come from the runtime document, so
// a new one is covered without being listed here.
func TestAnalyticsRoutesWithoutABackend_REST372(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-1"}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
		},
	}, &mockQueue{}, nil)

	query := url.Values{
		"from":    {time.Now().Add(-24 * time.Hour).UTC().Format(time.RFC3339)},
		"to":      {time.Now().UTC().Format(time.RFC3339)},
		"job_id":  {uuid.NewString()},
		"job_ids": {uuid.NewString() + "," + uuid.NewString()},
	}.Encode()
	pathParam := regexp.MustCompile(`\{[^}]+\}`)

	doc := httptest.NewRecorder()
	srv.ServeHTTP(doc, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", http.NoBody))
	var spec struct {
		Paths map[string]map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(doc.Body.Bytes(), &spec))

	routes := 0
	for path, methods := range spec.Paths {
		if !strings.HasPrefix(path, "/v1/analytics/") || methods["get"] == nil {
			continue
		}
		routes++
		w := httptest.NewRecorder()
		target := pathParam.ReplaceAllString(path, uuid.NewString()) + "?" + query
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, target, "", "proj-1"))
		assert.Equal(t, http.StatusServiceUnavailable, w.Code, "%s: %s", path, w.Body.String())
	}
	require.GreaterOrEqual(t, routes, 30)
}
