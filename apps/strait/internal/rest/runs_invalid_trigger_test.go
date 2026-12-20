package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestRunsInvalidTriggerResponses(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		job    func() (*domain.Job, error)
		status int
		reason string
	}{
		{
			name:   "RUNS-002 a missing job is 404",
			job:    func() (*domain.Job, error) { return nil, store.ErrJobNotFound },
			status: http.StatusNotFound,
		},
		{
			name: "RUNS-004 a paused job is 409 with reason job_paused",
			job: func() (*domain.Job, error) {
				j := testEnabledJob("job-1")
				j.Paused = true
				return j, nil
			},
			status: http.StatusConflict,
			reason: "reason=job_paused",
		},
		{
			name: "RUNS-004 a disabled job is 400 with reason job_disabled",
			job: func() (*domain.Job, error) {
				j := testEnabledJob("job-1")
				j.Enabled = false
				return j, nil
			},
			status: http.StatusBadRequest,
			reason: "reason=job_disabled",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{GetJobFunc: func(context.Context, string) (*domain.Job, error) { return tc.job() }}
			mq := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
				assert.Fail(t, "a refused trigger must not create a run")
				return nil
			}}
			srv := newTestServer(t, ms, mq, nil)

			for _, body := range []string{`{}`, `{"dry_run":true}`} {
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body, "proj-1"))

				require.Equal(t, tc.status, rec.Code, rec.Body.String())
				if tc.reason != "" {
					assert.Contains(t, rec.Body.String(), tc.reason)
				}
			}
		})
	}
}

func TestRunsDryRunWritesNothing(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-015 a dry run with a key creates no run and claims no key", func(t *testing.T) {
		t.Parallel()
		// The mock panics on any store method without a func, so a write fails the test.
		ms := &APIStoreMock{
			GetJobFunc: func(context.Context, string) (*domain.Job, error) { return testEnabledJob("job-1"), nil },
		}
		mq := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
			assert.Fail(t, "a dry run must not enqueue")
			return nil
		}}
		srv := newTestServer(t, ms, mq, nil)

		req := authedProjectRequest(http.MethodPost, "/v2/jobs/job-1/trigger", `{"dry_run":true,"payload":{"a":1}}`, "proj-1")
		req.Header.Set("Idempotency-Key", "dry-run-key")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "payload_hash")
	})
}
