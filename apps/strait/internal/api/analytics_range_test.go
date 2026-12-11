package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
)

// The range endpoints share one reading of their parameters. A limit of zero
// asks for the default on some and is out of range on others, and a failed read
// is an error of the server that says nothing of its cause.
func TestREST389_RangeAnalyticsReadTheirParametersAndFailAlike(t *testing.T) {
	t.Parallel()

	var limits []int
	as := &AnalyticsStoreMock{
		GetTopFailingJobsFunc: func(_ context.Context, projectID string, _, _ time.Time, limit int) ([]store.TopFailingJob, error) {
			assert.Equal(t, "proj-1", projectID)
			limits = append(limits, limit)
			return nil, nil
		},
		GetTagSummaryFunc: func(_ context.Context, _ string, _, _ time.Time, limit int) ([]store.TagSummary, error) {
			limits = append(limits, limit)
			return nil, nil
		},
		GetRunSummaryFunc: func(context.Context, string, time.Time, time.Time) (*store.RunSummary, error) {
			return nil, errors.New("replica is down")
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, as, &mockQueue{})
	get := func(path string, params ...string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		url := analyticsURL(path, validFrom(), validTo(), params...)
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, url, "", "proj-1"))
		return w
	}

	assert.Equal(t, http.StatusOK, get("jobs/top-failing").Code)
	assert.Equal(t, http.StatusOK, get("jobs/top-failing", "limit", "0").Code)
	assert.Equal(t, http.StatusOK, get("tags/summary").Code)
	refused := get("tags/summary", "limit", "0")
	assert.Equal(t, http.StatusBadRequest, refused.Code)
	assert.Contains(t, refused.Body.String(), "limit must be between 1 and 500")
	assert.Equal(t, http.StatusBadRequest, get("jobs/top-failing", "limit", "101").Code)
	assert.Equal(t, []int{10, 10, 50}, limits)

	failed := get("runs/summary")
	assert.Equal(t, http.StatusInternalServerError, failed.Code)
	assert.NotContains(t, failed.Body.String(), "replica is down")
}
