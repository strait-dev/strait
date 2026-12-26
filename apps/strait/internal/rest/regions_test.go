package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestLaunchInactiveRegionsEndpointNotRouted(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/regions", ""))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleGetProjectSettingsDoesNotExposeDefaultRegion_REST139(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetProjectSettingsFunc: func(context.Context, store.ProjectScope) (domain.ProjectSettings, error) {
			return domain.ProjectSettings{MaxKeyLifetimeDays: 30}, nil
		},
	}
	srv := newUsageTestServer(t, withProjectOrgs(ms, map[string]string{"proj-1": "org-1"}), nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, internalSecretRequestWithProject(http.MethodGet, "/v2/settings/general/", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))

	if _, ok := body["default_region"]; ok {
		require.Failf(t, "test failure",

			"project settings exposed launch-inactive default_region: %#v", body)
	}
	if _, ok := body["plan_tier"]; ok {
		require.Failf(t, "test failure", "project settings exposed plan_tier: %#v", body)
	}
	require.InDelta(t, float64(30),
		body["max_key_lifetime_days"], 1e-9)
}

func TestHandleCreateJobDoesNotPersistOrReturnPreferredRegions(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreateJobFunc: func(_ context.Context, job *domain.Job) error {
			require.Empty(t,
				job.PreferredRegions)

			job.ID = "job-123"
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{
		"project_id": "proj-1",
		"name": "Test Job",
		"slug": "test-job",
		"endpoint_url": "https://example.com/callback"
	}`

	refused := httptest.NewRecorder()
	srv.ServeHTTP(refused, authedRequest(http.MethodPost, "/v2/jobs/", strings.Replace(body, "{", `{"preferred_regions": ["iad"],`, 1)))
	require.Equal(t, http.StatusUnprocessableEntity, refused.Code, refused.Body.String())

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	if _, ok := resp["preferred_regions"]; ok {
		require.Failf(t, "test failure",

			"create job response exposed launch-inactive preferred_regions: %#v", resp)
	}
}
