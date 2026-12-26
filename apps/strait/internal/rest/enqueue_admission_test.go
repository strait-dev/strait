package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
)

type fakeEnqueueAdmitter struct {
	calls atomic.Int32
	err   error
}

func (f *fakeEnqueueAdmitter) AdmitEnqueue(context.Context, string) error {
	f.calls.Add(1)
	return f.err
}

func TestIsSingleTriggerRequest(t *testing.T) {
	t.Parallel()
	cases := []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/v2/jobs/job-1/trigger", true},
		{http.MethodPost, "/v2/jobs/job-1/trigger/", true},
		{http.MethodPost, "/v2/jobs/job-1/bulk-trigger", false},
		{http.MethodPost, "/v2/jobs//trigger", false},
		{http.MethodPost, "/v2/jobs/job-1/runs/trigger", false},
		{http.MethodPost, "/v2/jobs/trigger", false},
		{http.MethodGet, "/v2/jobs/job-1/trigger", false},
		{http.MethodPost, "/v2/pipelines/wf-1/trigger", false},
	}
	for _, c := range cases {
		req := httptest.NewRequestWithContext(context.Background(), c.method, c.path, nil)
		assert.Equal(t, c.want, isSingleTriggerRequest(req), "%s %s", c.method, c.path)
	}
}

func TestAdmitEnqueueBeforeTx(t *testing.T) {
	t.Parallel()
	trigger := func(scopes ...string) *http.Request {
		ctx := context.WithValue(context.Background(), ctxScopesKey, scopes)
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
		return httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs/job-1/trigger", nil)
	}
	serverWith := func(admitter *fakeEnqueueAdmitter) *Server {
		return newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil).withEnqueueAdmitter(admitter)
	}

	t.Run("RUNS-298 a caller that may trigger takes its token before the transaction", func(t *testing.T) {
		t.Parallel()
		admitter := &fakeEnqueueAdmitter{}
		rec := httptest.NewRecorder()
		ctx, proceed := serverWith(admitter).admitEnqueueBeforeTx(rec, trigger(domain.PermissionJobsTrigger), "proj-1")
		require.True(t, proceed)
		assert.Equal(t, int32(1), admitter.calls.Load())
		assert.NotNil(t, ctx)
	})

	t.Run("RUNS-298 a caller that may not trigger takes nothing", func(t *testing.T) {
		t.Parallel()
		admitter := &fakeEnqueueAdmitter{}
		rec := httptest.NewRecorder()
		_, proceed := serverWith(admitter).admitEnqueueBeforeTx(rec, trigger(domain.PermissionJobsRead), "proj-1")
		assert.True(t, proceed, "the request goes on to be refused by its permission check")
		assert.Zero(t, admitter.calls.Load(), "a key that may not trigger cannot spend the project's bucket")
	})

	t.Run("RUNS-298 an empty bucket answers 429 with the retry delay", func(t *testing.T) {
		t.Parallel()
		admitter := &fakeEnqueueAdmitter{err: &queue.ThrottledError{ProjectID: "proj-1", RetryAfter: 2 * time.Second}}
		rec := httptest.NewRecorder()
		_, proceed := serverWith(admitter).admitEnqueueBeforeTx(rec, trigger(domain.PermissionJobsTrigger), "proj-1")
		assert.False(t, proceed)
		assert.Equal(t, http.StatusTooManyRequests, rec.Code)
		assert.Equal(t, "2", rec.Header().Get("Retry-After"))
		assert.Contains(t, rec.Body.String(), ErrorCodeEnqueueThrottled)
	})

	t.Run("RUNS-298 a statement that timed out is told to retry, not failed", func(t *testing.T) {
		t.Parallel()
		admitter := &fakeEnqueueAdmitter{err: context.DeadlineExceeded}
		rec := httptest.NewRecorder()
		_, proceed := serverWith(admitter).admitEnqueueBeforeTx(rec, trigger(domain.PermissionJobsTrigger), "proj-1")
		assert.False(t, proceed)
		assert.Equal(t, http.StatusTooManyRequests, rec.Code)
		assert.Equal(t, "1", rec.Header().Get("Retry-After"))
	})

	t.Run("RUNS-298 any other failure answers 500", func(t *testing.T) {
		t.Parallel()
		admitter := &fakeEnqueueAdmitter{err: errors.New("bucket unreadable")}
		rec := httptest.NewRecorder()
		_, proceed := serverWith(admitter).admitEnqueueBeforeTx(rec, trigger(domain.PermissionJobsTrigger), "proj-1")
		assert.False(t, proceed)
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
	})
}

func (s *Server) withEnqueueAdmitter(a enqueueAdmitter) *Server {
	s.enqueueAdmitter = a
	return s
}

type fakeLeasePreparer struct {
	projects chan []string
}

func (f *fakeLeasePreparer) PrepareLeases(_ context.Context, projectIDs []string) {
	f.projects <- projectIDs
}

func TestIsPipelineTriggerRequest(t *testing.T) {
	t.Parallel()
	cases := []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/v2/pipelines/wf-1/trigger", true},
		{http.MethodPost, "/v2/pipelines/wf-1/trigger/", true},
		{http.MethodPost, "/v2/pipelines//trigger", false},
		{http.MethodPost, "/v2/pipelines/wf-1/runs/trigger", false},
		{http.MethodPost, "/v2/pipelines/wf-1/trigger/bulk", false},
		{http.MethodGet, "/v2/pipelines/wf-1/trigger", false},
		{http.MethodPost, "/v2/jobs/job-1/trigger", false},
	}
	for _, c := range cases {
		req := httptest.NewRequestWithContext(context.Background(), c.method, c.path, nil)
		assert.Equal(t, c.want, isPipelineTriggerRequest(req), "%s %s", c.method, c.path)
	}
}

func TestPrepareLeaseBeforeTx(t *testing.T) {
	t.Parallel()
	request := func(path string, scopes ...string) *http.Request {
		ctx := context.WithValue(context.Background(), ctxScopesKey, scopes)
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
		return httptest.NewRequestWithContext(ctx, http.MethodPost, path, nil)
	}
	serverWith := func(preparer *fakeLeasePreparer) *Server {
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		srv.leasePreparer = preparer
		return srv
	}

	t.Run("a caller that may trigger pipelines has the lease of its project topped up", func(t *testing.T) {
		t.Parallel()
		preparer := &fakeLeasePreparer{projects: make(chan []string, 1)}
		serverWith(preparer).prepareLeaseBeforeTx(request("/v2/pipelines/wf-1/trigger", domain.PermissionPipelinesTrigger), "proj-1")
		assert.Equal(t, []string{"proj-1"}, <-preparer.projects)
	})

	t.Run("a caller that may not trigger pipelines prepares nothing", func(t *testing.T) {
		t.Parallel()
		preparer := &fakeLeasePreparer{projects: make(chan []string, 1)}
		serverWith(preparer).prepareLeaseBeforeTx(request("/v2/pipelines/wf-1/trigger", domain.PermissionJobsRead), "proj-1")
		assert.Empty(t, preparer.projects)
	})

	t.Run("a request that does not trigger a pipeline prepares nothing", func(t *testing.T) {
		t.Parallel()
		preparer := &fakeLeasePreparer{projects: make(chan []string, 1)}
		serverWith(preparer).prepareLeaseBeforeTx(request("/v2/jobs/job-1/trigger", domain.PermissionPipelinesTrigger), "proj-1")
		assert.Empty(t, preparer.projects)
	})

	t.Run("a server whose queue has no lease to prepare goes on", func(t *testing.T) {
		t.Parallel()
		assert.NotPanics(t, func() {
			newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil).
				prepareLeaseBeforeTx(request("/v2/pipelines/wf-1/trigger", domain.PermissionPipelinesTrigger), "proj-1")
		})
	})
}
