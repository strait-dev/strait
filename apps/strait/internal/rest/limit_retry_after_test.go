package rest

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

// TestLimits_EveryLimitRefusalCarriesRetryAfter holds each refusal of a trigger at a limit
// that frees itself with time to the same answer: 429 with a Retry-After header.
func TestLimits_EveryLimitRefusalCarriesRetryAfter(t *testing.T) {
	t.Parallel()

	const single, bulk = "/v2/jobs/job-rate/trigger", "/v2/jobs/job-rate/bulk-trigger"
	for _, tc := range []struct {
		name, path, body string
		recent           int
		spent            int64
	}{
		{name: "RUNS-198 a single trigger at the job rate limit", path: single, body: `{}`, recent: 2},
		{name: "RUNS-203 a bulk trigger whose first item is past the job rate limit", path: bulk, body: `{"items":[{},{}]}`, recent: 2},
		{name: "RUNS-203 a bulk trigger whose second item is past the job rate limit", path: bulk, body: `{"items":[{},{}]}`, recent: 1},
		{name: "REST-090 a single trigger past the daily cost budget", path: single, body: `{}`, spent: 5000},
		{name: "REST-090 a bulk trigger past the daily cost budget", path: bulk, body: `{"items":[{},{}]}`, spent: 5000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			job := testEnabledJob("job-rate")
			job.RateLimitMax = 2
			job.RateLimitWindowSecs = 60
			st := &APIStoreMock{
				GetJobFunc: func(context.Context, string) (*domain.Job, error) { return job, nil },
				GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
					return &store.ProjectQuota{ProjectID: scope.ProjectID(), MaxDailyCostMicrousd: 5000, Timezone: "UTC"}, nil
				},
				SumProjectDailyCostMicrousdFunc: func(context.Context, string, string) (int64, error) { return tc.spent, nil },
				CountRunsForJobSinceFunc:        func(context.Context, string, time.Duration) (int, error) { return tc.recent, nil },
			}
			srv := newTestServer(t, st, &mockQueue{}, nil)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, tc.path, tc.body))

			require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
			assert.NotEmpty(t, w.Header().Get("Retry-After"), w.Body.String())
		})
	}
}
