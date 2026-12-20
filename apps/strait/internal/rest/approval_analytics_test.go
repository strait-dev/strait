package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func approvalStatsURL(from, to string) string {
	v := url.Values{}
	v.Set("from", from)
	v.Set("to", to)
	return "/v2/analytics/approvals?" + v.Encode()
}

func TestHandleGetApprovalStats_MissingParams(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})

	w := httptest.NewRecorder()
	r := authedProjectRequest("GET", "/v2/analytics/approvals", "", "proj-1")
	srv.ServeHTTP(w, r)
	require.Equal(t, 400, w.Code)
}

func TestHandleGetApprovalStats_InvalidTimeRange(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})

	to := time.Now().Add(-48 * time.Hour).UTC().Format(time.RFC3339)
	from := time.Now().UTC().Format(time.RFC3339)
	w := httptest.NewRecorder()
	r := authedProjectRequest("GET", approvalStatsURL(from, to), "", "proj-1")
	srv.ServeHTTP(w, r)
	require.Equal(t, 400, w.Code)
}

func TestHandleGetApprovalStats_TooWideRange(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})

	from := time.Now().Add(-100 * 24 * time.Hour).UTC().Format(time.RFC3339)
	to := time.Now().UTC().Format(time.RFC3339)
	w := httptest.NewRecorder()
	r := authedProjectRequest("GET", approvalStatsURL(from, to), "", "proj-1")
	srv.ServeHTTP(w, r)
	require.Equal(t, 400, w.Code)
}

func TestHandleGetApprovalStats_StoreError(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetApprovalStatsFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.ApprovalStats, error) {
			return nil, errors.New("db error")
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})

	from := time.Now().Add(-24 * time.Hour).UTC().Format(time.RFC3339)
	to := time.Now().UTC().Format(time.RFC3339)
	w := httptest.NewRecorder()
	r := authedProjectRequest("GET", approvalStatsURL(from, to), "", "proj-1")
	srv.ServeHTTP(w, r)
	require.Equal(t, 500, w.Code)
}

func TestHandleGetApprovalStats_EmptyResults(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetApprovalStatsFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.ApprovalStats, error) {
			return &store.ApprovalStats{}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})

	from := time.Now().Add(-24 * time.Hour).UTC().Format(time.RFC3339)
	to := time.Now().UTC().Format(time.RFC3339)
	w := httptest.NewRecorder()
	r := authedProjectRequest("GET", approvalStatsURL(from, to), "", "proj-1")
	srv.ServeHTTP(w, r)
	require.Equal(t, 200, w.Code)

	var stats store.ApprovalStats
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &stats,
	))
	assert.Equal(t, 0, stats.TotalRequested)
}

func TestHandleGetApprovalStats_Success(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetApprovalStatsFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.ApprovalStats, error) {
			return &store.ApprovalStats{
				TotalRequested:      10,
				TotalApproved:       7,
				TotalTimedOut:       2,
				TotalPending:        1,
				AvgApprovalTimeSecs: 120.5,
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})

	from := time.Now().Add(-24 * time.Hour).UTC().Format(time.RFC3339)
	to := time.Now().UTC().Format(time.RFC3339)
	w := httptest.NewRecorder()
	r := authedProjectRequest("GET", approvalStatsURL(from, to), "", "proj-1")
	srv.ServeHTTP(w, r)
	require.Equal(t, 200, w.Code)

	var stats store.ApprovalStats
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &stats,
	))
	assert.Equal(t, 10, stats.TotalRequested)
	assert.Equal(t, 7, stats.TotalApproved)
}
