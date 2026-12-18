package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A bulk item and a single trigger of one job must give runs that live equally
// long: counted from when the run is due, not from when it was asked for.
func TestTRIG101_BulkItemExpiryFollowsTheSingleTriggerRule(t *testing.T) {
	t.Parallel()

	const defaultTTL = 3600
	due := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	scheduled := `"scheduled_at":"` + due.Format(time.RFC3339) + `"`

	tests := map[string]struct {
		jobTTL int
		fields string
		ttl    time.Duration
	}{
		"server default ttl": {fields: scheduled, ttl: defaultTTL * time.Second},
		"job ttl":            {jobTTL: 600, fields: scheduled, ttl: 10 * time.Minute},
		"item ttl":           {jobTTL: 600, fields: scheduled + `,"ttl_secs":120`, ttl: 2 * time.Minute},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var enqueued *domain.JobRun
			srv := newRunSettingsTestServer(t,
				domain.Job{ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30, RunTTLSecs: tt.jobTTL},
				func(run *domain.JobRun) { enqueued = run })
			srv.config.DefaultRunTTLSecs = defaultTTL

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk",
				`{"items":[{`+tt.fields+`}]}`, "proj-1"))

			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			require.NotNil(t, enqueued)
			require.NotNil(t, enqueued.ExpiresAt)
			assert.WithinDuration(t, due.Add(tt.ttl), *enqueued.ExpiresAt, time.Second)
		})
	}

	t.Run("an item that runs now counts from now", func(t *testing.T) {
		t.Parallel()
		var enqueued *domain.JobRun
		srv := newRunSettingsTestServer(t,
			domain.Job{ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30},
			func(run *domain.JobRun) { enqueued = run })
		srv.config.DefaultRunTTLSecs = defaultTTL
		w := httptest.NewRecorder()
		before := time.Now()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk",
			`{"items":[{}]}`, "proj-1"))

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.NotNil(t, enqueued)
		assert.WithinDuration(t, before.Add(defaultTTL*time.Second), *enqueued.ExpiresAt, 5*time.Second)
	})
}

// dependenciesMet is the dependency gate of a job that has nothing to wait for.
func dependenciesMet(context.Context, *domain.JobRun) (bool, error) { return true, nil }

// oneDependency gives every job a dependency, without which its gate is not asked.
func oneDependency(context.Context, string, int, *domain.PageCursor) ([]domain.JobDependency, error) {
	return []domain.JobDependency{{DependsOnJobID: "job-up", Condition: "completed"}}, nil
}

// newBulkParityServer serves bulk triggers of one enabled job whose dependency
// gate answers satisfied. It records the runs the intake creates, those that
// wait apart.
type bulkParityServer struct {
	*Server

	enqueued []*domain.JobRun
	stored   []*domain.JobRun
	// intakes counts the calls that created runs.
	intakes int
}

func newBulkParityServer(t *testing.T, satisfied bool) *bulkParityServer {
	t.Helper()
	p := &bulkParityServer{}
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30}, nil
		},
		ListJobDependenciesFunc: oneDependency,
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) {
			return satisfied, nil
		},
	}
	p.Server = newTestServer(t, ms, &mockQueue{createRunsFn: func(_ context.Context, _ store.DBTX, runs []*domain.JobRun, _ bool) ([]string, error) {
		p.intakes++
		for _, run := range runs {
			if run.Status == domain.RunStateWaiting {
				p.stored = append(p.stored, run)
			} else {
				p.enqueued = append(p.enqueued, run)
			}
		}
		return make([]string, len(runs)), nil
	}}, nil)
	// A payload over the payload limit still has to reach the handler.
	p.maxRequestBodySize = 2 * maxPayloadSize
	return p
}

func (p *bulkParityServer) bulk(items string, headers map[string]string) *httptest.ResponseRecorder {
	req := authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk", `{"items":[`+items+`]}`, "proj-1")
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, req)
	return w
}

func TestTRIG102_BulkItemsGetTheSingleTriggerValidation(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		item    string
		headers map[string]string
		status  int
	}{
		"priority above the range":   {item: `{"priority":11}`, status: http.StatusUnprocessableEntity},
		"priority below the range":   {item: `{"priority":-1}`, status: http.StatusUnprocessableEntity},
		"concurrency_key too long":   {item: `{"concurrency_key":"` + strings.Repeat("k", 257) + `"}`, status: http.StatusUnprocessableEntity},
		"payload too large":          {item: `{"payload":"` + strings.Repeat("p", maxPayloadSize) + `"}`, status: http.StatusBadRequest},
		"ttl_secs above the maximum": {item: `{"ttl_secs":2592001}`, status: http.StatusUnprocessableEntity},
		"traceparent too long": {
			item: `{}`, headers: map[string]string{"Traceparent": strings.Repeat("t", 257)}, status: http.StatusBadRequest,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newBulkParityServer(t, true)

			// The valid first item must not survive the refusal of the second.
			w := p.bulk(`{},`+tt.item, tt.headers)

			assert.Equal(t, tt.status, w.Code, w.Body.String())
			assert.Empty(t, p.enqueued)
			assert.Empty(t, p.stored)
		})
	}

	t.Run("the refusal names the item", func(t *testing.T) {
		t.Parallel()
		w := newBulkParityServer(t, true).bulk(`{},{"priority":11}`, nil)
		assert.Contains(t, w.Body.String(), "item 1")
		assert.Contains(t, w.Body.String(), "priority")
	})
}

func TestTRIG103_BulkItemsPassTheDependencyGate(t *testing.T) {
	t.Parallel()

	t.Run("an unmet dependency holds the run", func(t *testing.T) {
		t.Parallel()
		p := newBulkParityServer(t, false)

		w := p.bulk(`{"payload":{"dependency_key":"order-7"}}`, nil)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Empty(t, p.enqueued, "a held run is not enqueued")
		require.Len(t, p.stored, 1)
		assert.Equal(t, domain.RunStateWaiting, p.stored[0].Status)
		assert.Equal(t, "order-7", p.stored[0].Metadata["dependency_key"])
		assert.NotEmpty(t, p.stored[0].BatchID)
		assert.Contains(t, w.Body.String(), `"status":"waiting"`)
		assert.Contains(t, w.Body.String(), `"created":1`)
	})

	t.Run("a met dependency enqueues the run with its dependency key", func(t *testing.T) {
		t.Parallel()
		p := newBulkParityServer(t, true)

		w := p.bulk(`{"payload":{"dependency_key":"order-7"}}`, nil)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.Len(t, p.enqueued, 1)
		assert.Equal(t, domain.RunStateQueued, p.enqueued[0].Status)
		assert.Equal(t, "order-7", p.enqueued[0].Metadata["dependency_key"])
	})
}

func TestTRIG104_BulkRunsCarryTheRequestsTraceMetadata(t *testing.T) {
	t.Parallel()
	const (
		traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		sentryTrace = "0123456789abcdef0123456789abcdef-0123456789abcdef-1"
	)
	p := newBulkParityServer(t, true)

	w := p.bulk(`{},{}`, map[string]string{"Traceparent": traceparent, "Sentry-Trace": sentryTrace, "Baggage": "sentry-release=1"})

	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Len(t, p.enqueued, 2)
	for _, run := range p.enqueued {
		assert.Equal(t, traceparent, run.Metadata[domain.RunMetadataTraceParent])
		assert.Equal(t, sentryTrace, run.Metadata[domain.RunMetadataSentryTrace])
		assert.Equal(t, "sentry-release=1", run.Metadata[domain.RunMetadataSentryBaggage])
		assert.Equal(t, "POST /v1/jobs/{jobID}/trigger/bulk", run.Metadata[domain.RunMetadataSentryRoute])
	}
}
