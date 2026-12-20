package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func TestHandleGetCostAnalytics_Success(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetCostAnalyticsFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.CostAnalytics, error) {
			return &store.CostAnalytics{
				TotalSpendMicrousd:   456,
				ReportedCostMicrousd: 789,
				ByJob:                make([]store.CostByJob, 0),
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	now := time.Now().UTC()
	from := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)
	to := now.Format(time.RFC3339)
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from="+from+"&to="+to, "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&body))
	require.InDelta(t, float64(456),
		body["total_spend_microusd"], 1e-9)
	require.InDelta(t, float64(789), body["reported_cost_microusd"], 1e-9, "USE-061 reported cost has its own field")

	retiredCostField := strings.Join([]string{"total", "ai", "cost", "microusd"}, "_")
	for _, stale := range []string{
		retiredCostField,
		"total_tokens",
		"by_model",
		"total_usage_cost_microusd",
		"total_compute_cost_microusd",
		"usage_cost_microusd",
		"compute_cost_microusd",
	} {
		if _, ok := body[stale]; ok {
			require.Failf(t, "test failure",

				"launch response must not expose %q: %s", stale, w.Body.String())
		}
	}
}

func TestHandleGetCostTrends_SuccessUsesSpendFields(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetCostTrendsFunc: func(_ context.Context, _ string, _, _ time.Time) ([]store.CostTrendPoint, error) {
			return []store.CostTrendPoint{
				{
					Period:        "2026-06-04T10:00:00Z",
					SpendMicrousd: 789,
					RunCount:      3,

					ReportedCostMicrousd: 55,
				},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	now := time.Now().UTC()
	from := now.Add(-24 * time.Hour).Format(time.RFC3339)
	to := now.Format(time.RFC3339)
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/cost-trends?from="+from+"&to="+to, "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var page Page[map[string]any]
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&page))
	body := page.Data
	require.Len(t,
		body, 1)
	require.InDelta(t, float64(789),
		body[0]["spend_microusd"], 1e-9)
	require.InDelta(t, float64(55), body[0]["reported_cost_microusd"], 1e-9, "USE-061 reported cost has its own field")

	for _, stale := range []string{"usage_cost_microusd", "compute_cost_microusd"} {
		if _, ok := body[0][stale]; ok {
			require.Failf(t, "test failure",

				"launch trend response must not expose %q: %s", stale, w.Body.String())
		}
	}
}

func TestHandleGetCostAnalytics_MissingFrom(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?to=2025-01-01T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetCostAnalytics_MissingTo(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from=2025-01-01T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetCostAnalytics_InvalidFromFormat(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from=not-a-date&to=2025-01-01T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetCostAnalytics_InvalidToFormat(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from=2025-01-01T00:00:00Z&to=not-a-date", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetCostAnalytics_ToBeforeFrom(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from=2025-06-01T00:00:00Z&to=2025-01-01T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetCostAnalytics_ExceedsMaxWindow(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from=2025-01-01T00:00:00Z&to=2025-04-02T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "90 days")
}

func TestHandleGetCostAnalytics_ExactlyMaxWindow(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetCostAnalyticsFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.CostAnalytics, error) {
			return &store.CostAnalytics{
				ByJob: make([]store.CostByJob, 0),
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/costs?from=2025-01-01T00:00:00Z&to=2025-04-01T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestHandleGetCostTrends_ExceedsMaxWindow(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/cost-trends?from=2025-01-01T00:00:00Z&to=2025-04-02T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetTopCosts_ExceedsMaxWindow(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/top-costs?from=2025-01-01T00:00:00Z&to=2025-04-02T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetCostInsights_ExceedsMaxWindow(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/cost-insights?from=2025-01-01T00:00:00Z&to=2025-04-02T00:00:00Z", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetTopCosts_ValidLimit(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetTopCostsFunc: func(_ context.Context, _ string, _, _ time.Time, _ int) ([]store.TopCostItem, error) {
			return []store.TopCostItem{}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	now := time.Now().UTC()
	from := now.Add(-7 * 24 * time.Hour).Format(time.RFC3339)
	to := now.Format(time.RFC3339)
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/top-costs?from="+from+"&to="+to+"&limit=50", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestHandleGetTopCosts_LimitTooHigh(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	now := time.Now().UTC()
	from := now.Add(-7 * 24 * time.Hour).Format(time.RFC3339)
	to := now.Format(time.RFC3339)
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/top-costs?from="+from+"&to="+to+"&limit=200", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleGetTopCosts_StoreError(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetTopCostsFunc: func(_ context.Context, _ string, _, _ time.Time, _ int) ([]store.TopCostItem, error) {
			return nil, errors.New("db error")
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	now := time.Now().UTC()
	from := now.Add(-7 * 24 * time.Hour).Format(time.RFC3339)
	to := now.Format(time.RFC3339)
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/analytics/top-costs?from="+from+"&to="+to, "", "proj-1"))
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}
