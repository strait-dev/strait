package rest

import (
	"context"
	"encoding/json"
	"net"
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

	"strait/internal/clickhouse"
	"strait/internal/domain"
)

// The analytics routes of the runtime document, each with a query it accepts. A new
// route is covered without being listed here.
func analyticsTargets(t *testing.T, srv *Server) []string {
	t.Helper()
	query := url.Values{
		"from":        {time.Now().Add(-24 * time.Hour).UTC().Format(time.RFC3339)},
		"to":          {time.Now().UTC().Format(time.RFC3339)},
		"job_id":      {uuid.NewString()},
		"pipeline_id": {uuid.NewString()},
		"job_ids":     {uuid.NewString() + "," + uuid.NewString()},
	}.Encode()
	pathParam := regexp.MustCompile(`\{[^}]+\}`)

	doc := httptest.NewRecorder()
	srv.ServeHTTP(doc, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", http.NoBody))
	var spec struct {
		Paths map[string]map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(doc.Body.Bytes(), &spec))

	var targets []string
	for path, methods := range spec.Paths {
		if strings.HasPrefix(path, "/v2/analytics/") && methods["get"] != nil {
			targets = append(targets, pathParam.ReplaceAllString(path, uuid.NewString())+"?"+query)
		}
	}
	require.GreaterOrEqual(t, len(targets), 29)
	return targets
}

// analyticsServer answers analytics from backend. Its Postgres store finds every job
// and pipeline, and answers nothing else.
func analyticsServer(t *testing.T, backend AnalyticsStore) *Server {
	t.Helper()
	return newTestServerWithAnalytics(t, &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
		},
	}, backend, &mockQueue{})
}

func TestEveryAnalyticsRouteSaysWhyItHasNoAnswer_REST372(t *testing.T) {
	t.Parallel()
	client, err := clickhouse.New(clickhouse.Config{URL: "clickhouse://127.0.0.1:1", Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	silent, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, silent.Close()) })
	slow, err := clickhouse.New(clickhouse.Config{URL: "clickhouse://" + silent.Addr().String() + "?dial_timeout=100ms", Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, slow.Close()) })

	for name, tc := range map[string]struct {
		backend AnalyticsStore
		status  int
		code    string
	}{
		"INS-024 no ClickHouse is configured":    {nil, http.StatusServiceUnavailable, ErrorCodeAnalyticsNotConfigured},
		"INS-092 ClickHouse is down":             {clickhouse.NewAnalyticsStore(client, nil), http.StatusServiceUnavailable, ErrorCodeAnalyticsUnavailable},
		"INS-025 ClickHouse accepts and is mute": {clickhouse.NewAnalyticsStore(slow, nil), http.StatusGatewayTimeout, ErrorCodeAnalyticsTimeout},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := analyticsServer(t, tc.backend)
			for _, target := range analyticsTargets(t, srv) {
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, target, "", "proj-1"))
				require.Equal(t, tc.status, w.Code, "%s: %s", target, w.Body.String())
				var answer ErrorResponse
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer), target)
				assert.Equal(t, tc.code, answer.Error.Code, target)
				assert.NotContains(t, w.Body.String(), "127.0.0.1", "the address stays in the log")
			}
		})
	}
}
