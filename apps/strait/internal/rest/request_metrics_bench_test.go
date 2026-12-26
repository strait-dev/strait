package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/telemetry"
)

func requestMetricsHarness(tb testing.TB) (*Server, *sdkmetric.ManualReader) {
	tb.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	tb.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	meter := provider.Meter("request-metrics-test")
	duration, err := meter.Float64Histogram("strait_http_request_duration_seconds")
	require.NoError(tb, err)
	inflight, err := meter.Int64UpDownCounter("strait_http_inflight_requests")
	require.NoError(tb, err)
	return &Server{metrics: &telemetry.Metrics{HTTPRequestDuration: duration, HTTPInflightRequests: inflight}}, reader
}

// BenchmarkRequestMetrics is the per-request metric middleware with a real SDK
// meter behind it.
func BenchmarkRequestMetrics(b *testing.B) {
	srv, _ := requestMetricsHarness(b)
	handler := srv.requestMetrics(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/", nil)
	rec := &headerOnlyWriter{header: make(http.Header)}
	b.ReportAllocs()
	for b.Loop() {
		handler.ServeHTTP(rec, req)
	}
}

// TestRequestMetricsReusesOuterWrapResponseWriter checks that the middleware
// reads the status from the response writer it was given when it already
// tracks a status.
func TestRequestMetricsReusesOuterWrapResponseWriter(t *testing.T) {
	t.Parallel()

	srv, reader := requestMetricsHarness(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	outer := chimw.NewWrapResponseWriter(rec, req.ProtoMajor)
	srv.requestMetrics(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})).ServeHTTP(outer, req)

	require.Equal(t, http.StatusCreated, rec.Code)
	require.Equal(t, http.StatusCreated, outer.Status())

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var recorded uint64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			histogram, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}
			for _, point := range histogram.DataPoints {
				status, _ := point.Attributes.Value("status")
				if status.AsInt64() == http.StatusCreated {
					recorded += point.Count
				}
			}
		}
	}
	require.Equal(t, uint64(1), recorded)
}

// Requests of different statuses land in different series, and an unusual
// status still records.
func TestRequestMetricsRecordsEachStatus(t *testing.T) {
	t.Parallel()

	srv, reader := requestMetricsHarness(t)
	for _, status := range []int{http.StatusOK, http.StatusOK, http.StatusNotFound, 599, 99, 700} {
		handler := srv.requestMetrics(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		handler.ServeHTTP(&headerOnlyWriter{header: make(http.Header)}, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	}

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	counts := map[int64]uint64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			histogram, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}
			for _, point := range histogram.DataPoints {
				status, _ := point.Attributes.Value("status")
				counts[status.AsInt64()] += point.Count
			}
		}
	}
	require.Equal(t, map[int64]uint64{200: 2, 404: 1, 599: 1, 99: 1, 700: 1}, counts)
}

// Requests of one route share a series even when the path ids differ, and an
// unmatched path never becomes a metric label.
func TestRequestMetricsRecordsBoundedRouteAndMethod(t *testing.T) {
	t.Parallel()

	srv, reader := requestMetricsHarness(t)
	handler := srv.requestMetrics(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))

	matched := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs/job-1", nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.RoutePatterns = []string{"/v2/jobs/{job_id}"}
	matched = matched.WithContext(context.WithValue(matched.Context(), chi.RouteCtxKey, routeCtx))
	handler.ServeHTTP(&headerOnlyWriter{header: make(http.Header)}, matched)

	unmatched := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/not-a-route/secret-value", nil)
	handler.ServeHTTP(&headerOnlyWriter{header: make(http.Header)}, unmatched)

	oddMethod := httptest.NewRequestWithContext(t.Context(), "X-Spoof-1", "/not-a-route", nil)
	handler.ServeHTTP(&headerOnlyWriter{header: make(http.Header)}, oddMethod)
	otherOddMethod := httptest.NewRequestWithContext(t.Context(), "X-Spoof-2", "/not-a-route", nil)
	handler.ServeHTTP(&headerOnlyWriter{header: make(http.Header)}, otherOddMethod)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	type pointKey struct {
		method, route string
		status        int64
	}
	counts := map[pointKey]uint64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			histogram, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}
			for _, point := range histogram.DataPoints {
				method, _ := point.Attributes.Value("method")
				route, _ := point.Attributes.Value("route")
				status, _ := point.Attributes.Value("status")
				counts[pointKey{method: method.AsString(), route: route.AsString(), status: status.AsInt64()}] += point.Count
			}
		}
	}
	assert.Equal(t, map[pointKey]uint64{
		{method: "GET", route: "/v2/jobs/{job_id}", status: 404}: 1,
		{method: "POST", route: "unmatched", status: 404}:        1,
		{method: "OTHER", route: "unmatched", status: 404}:       2,
	}, counts)
}
