package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

type fakeResourceLimit struct {
	keys []usage.LimitKey
	err  error
}

func (f *fakeResourceLimit) AdmitCreate(_ context.Context, _ usage.DBTX, _ string, key usage.LimitKey) error {
	f.keys = append(f.keys, key)
	return f.err
}

func (f *fakeResourceLimit) LockCreate(context.Context, usage.DBTX, string, usage.LimitKey) error {
	return nil
}

func (f *fakeResourceLimit) AdmitSubscription(context.Context, usage.DBTX, string, string) error {
	f.keys = append(f.keys, usage.LimitSubscriptionsPerSource)
	return f.err
}

func newResourceLimitServer(t *testing.T, ms *APIStoreMock, limit ResourceLimit) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config:        &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:         ms,
		Queue:         &mockQueue{},
		ResourceLimit: limit,
	})
	closeOnCleanup(t, srv)
	return srv
}

func TestResourceLimitOnCreate(t *testing.T) {
	t.Parallel()

	type createCase struct {
		name string
		path string
		body string
		want []usage.LimitKey
		// stores returns the mock store and a counter of rows written.
		stores func() (*APIStoreMock, *int)
	}
	counted := func(ms *APIStoreMock, n *int) (*APIStoreMock, *int) { return ms, n }
	cases := []createCase{
		{
			name: "environment", path: "/v1/environments/",
			body: `{"project_id":"proj-1","name":"Staging","slug":"staging"}`,
			want: []usage.LimitKey{usage.LimitEnvironments},
			stores: func() (*APIStoreMock, *int) {
				n := 0
				return counted(&APIStoreMock{CreateEnvironmentFunc: func(context.Context, store.ProjectScope, *domain.Environment) error { n++; return nil }}, &n)
			},
		},
		{
			name: "log drain", path: "/v1/log-drains",
			body: `{"project_id":"proj-1","name":"d","drain_type":"http","endpoint_url":"https://example.com/logs","auth_type":"bearer","auth_config":{"token":"abc"}}`,
			want: []usage.LimitKey{usage.LimitLogDrains},
			stores: func() (*APIStoreMock, *int) {
				n := 0
				return counted(&APIStoreMock{CreateLogDrainFunc: func(context.Context, *domain.LogDrain) error { n++; return nil }}, &n)
			},
		},
		{
			name: "notification channel", path: "/v1/notification-channels",
			body: `{"channel_type":"slack","name":"alerts","config":{"webhook_url":"https://hooks.slack.com/services/T00/B00/abc"}}`,
			want: []usage.LimitKey{usage.LimitChannels},
			stores: func() (*APIStoreMock, *int) {
				n := 0
				return counted(&APIStoreMock{CreateNotificationChannelFunc: func(context.Context, *domain.NotificationChannel) error { n++; return nil }}, &n)
			},
		},
		{
			name: "job", path: "/v1/jobs/",
			body: `{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com"}`,
			want: []usage.LimitKey{usage.LimitJobs},
			stores: func() (*APIStoreMock, *int) {
				n := 0
				return counted(&APIStoreMock{CreateJobFunc: func(context.Context, *domain.Job) error { n++; return nil }}, &n)
			},
		},
		{
			name: "job with a cron schedule", path: "/v1/jobs/",
			body: `{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com","cron":"*/5 * * * *"}`,
			want: []usage.LimitKey{usage.LimitJobs, usage.LimitCronSchedules},
			stores: func() (*APIStoreMock, *int) {
				n := 0
				return counted(&APIStoreMock{CreateJobFunc: func(context.Context, *domain.Job) error { n++; return nil }}, &n)
			},
		},
	}

	for _, tc := range cases {
		t.Run("USE-124 "+tc.name+" under the limit is created after the check", func(t *testing.T) {
			t.Parallel()
			limit := &fakeResourceLimit{}
			ms, created := tc.stores()
			srv := newResourceLimitServer(t, ms, limit)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, tc.path, tc.body, "proj-1"))

			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			assert.Equal(t, tc.want, limit.keys)
			assert.Equal(t, 1, *created)
		})

		t.Run("USE-124 "+tc.name+" at the limit is 429 and writes no row", func(t *testing.T) {
			t.Parallel()
			limit := &fakeResourceLimit{err: &usage.OverLimitError{ProjectID: "proj-1", Kind: string(tc.want[0]), Limit: 3, Used: 3}}
			ms, created := tc.stores()
			srv := newResourceLimitServer(t, ms, limit)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, tc.path, tc.body, "proj-1"))

			require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "limit_exceeded")
			assert.Contains(t, w.Body.String(), string(tc.want[0]))
			assert.Zero(t, *created)
		})

		t.Run("USE-044 "+tc.name+" with the usage store down is 503 and writes no row", func(t *testing.T) {
			t.Parallel()
			limit := &fakeResourceLimit{err: &usage.DegradedError{Op: "count", Err: assert.AnError}}
			ms, created := tc.stores()
			srv := newResourceLimitServer(t, ms, limit)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, tc.path, tc.body, "proj-1"))

			require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "service_degraded")
			assert.Zero(t, *created)
		})
	}

	t.Run("without a limit seam creates are unchanged", func(t *testing.T) {
		t.Parallel()
		created := 0
		ms := &APIStoreMock{CreateEnvironmentFunc: func(context.Context, store.ProjectScope, *domain.Environment) error { created++; return nil }}
		srv := newResourceLimitServer(t, ms, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/", `{"project_id":"proj-1","name":"Staging","slug":"staging"}`, "proj-1"))

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Equal(t, 1, created)
	})
}

//nolint:paralleltest // swaps the process default logger.
func TestUsageCheckThatLosesToAnotherWrite(t *testing.T) {
	send := func(t *testing.T, limitErr error, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		ms := &APIStoreMock{CreateJobFunc: func(context.Context, *domain.Job) error { return nil }}
		srv := newResourceLimitServer(t, ms, &fakeResourceLimit{err: limitErr})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedRequest(http.MethodPost, path, body))
		return rec
	}
	item := `{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com"}`
	lost := func(code string) error {
		return &usage.DegradedError{Op: "lock", Err: &pgconn.PgError{Code: code, Message: "lost the lock " + code}}
	}

	for name, code := range map[string]string{"deadlock": "40P01", "lock timeout": "55P03"} {
		t.Run("REST-301 a "+name+" on a usage lock asks for a retry and is logged", func(t *testing.T) {
			logs := captureRunsLogs(t)

			rec := send(t, lost(code), "/v1/jobs/", item)

			assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), concurrentWriteMessage)
			assert.Contains(t, logs.String(), "lost the lock "+code)

			rec = send(t, lost(code), "/v1/jobs/batch", `{"jobs":[`+item+`]}`)

			assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), concurrentWriteMessage)
			assert.Contains(t, logs.String(), `"message":"batch job create"`)
		})
	}

	t.Run("REST-301 a usage store that cannot answer is logged with its cause", func(t *testing.T) {
		logs := captureRunsLogs(t)

		rec := send(t, &usage.DegradedError{Op: "count jobs", Err: errors.New("usage store is away")}, "/v1/jobs/batch", `{"jobs":[`+item+`]}`)

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "usage service degraded")
		assert.NotContains(t, rec.Body.String(), "usage store is away")
		assert.Contains(t, logs.String(), "usage store is away")
	})

	t.Run("REST-302 an item the API refuses is logged", func(t *testing.T) {
		logs := captureRunsLogs(t)

		rec := send(t, &usage.OverLimitError{ProjectID: "proj-1", Kind: "jobs", Limit: 1, Used: 1}, "/v1/jobs/batch", `{"jobs":[`+item+`]}`)

		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, logs.String(), `"message":"batch job create"`)
		assert.Contains(t, logs.String(), "project limit reached: jobs")
		assert.Contains(t, logs.String(), `"index":0`)
	})
}
