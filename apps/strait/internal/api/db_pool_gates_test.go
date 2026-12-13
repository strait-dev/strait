package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/config"
	"strait/internal/store"
)

const gateJobID = "0198c7e2-6f5a-7c3d-9b1e-2f4a6c8e0d11"

func TestUsesTriggerPool(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/v1/jobs/" + gateJobID + "/trigger", true},
		// No job has this id, so the request is refused before it creates anything.
		{http.MethodPost, "/v1/jobs/job-1/trigger", false},
		{http.MethodPost, "/v1/jobs/" + gateJobID + "/trigger/bulk", true},
		{http.MethodPost, "/v1/workflows/wf-1/trigger", true},
		{http.MethodPost, "/v1/events/order-1/send", true},
		{http.MethodPost, "/v1/events/prefix/order/send", true},
		{http.MethodPost, "/v1/events/dispatch", true},
		{http.MethodPost, "/v1/events/purge", false},
		{http.MethodGet, "/v1/events/order-1", false},
		{http.MethodGet, "/v1/jobs/job-1/trigger", false},
		{http.MethodPost, "/v1/jobs", false},
		{http.MethodPost, "/v1/workflows/wf-1/clone", false},
		{http.MethodGet, "/v1/runs/run-1", false},
	} {
		t.Run(fmt.Sprintf("DB-104 %s %s is a trigger: %t", tc.method, tc.path, tc.want), func(t *testing.T) {
			t.Parallel()
			marked := false
			markTriggers(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				marked = store.InTriggerContext(r.Context())
			})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil))
			assert.Equal(t, tc.want, marked)
		})
	}
}

// Each pool that serves requests refuses only its own.
func TestDBBackpressureRefusesOnlyTheFullPool(t *testing.T) {
	t.Parallel()

	const (
		trigger   = "/v1/jobs/" + gateJobID + "/trigger"
		read      = "/v1/jobs"
		analytics = "/v1/analytics/performance"
	)
	methods := map[string]string{trigger: http.MethodPost, read: http.MethodGet, analytics: http.MethodGet}
	full, free := newMockPoolStatter(10, 10), newMockPoolStatter(0, 10)

	for _, tc := range []struct {
		name                    string
		api, trigger, analytics PoolStatter
		refused, pool           string
	}{
		{name: "DB-104 a full trigger pool refuses triggers", api: free, trigger: full, analytics: free, refused: trigger, pool: "trigger"},
		{name: "DB-105 a full API pool refuses the requests on it", api: full, trigger: free, analytics: free, refused: read, pool: "api"},
		{name: "DB-106 a full analytics pool refuses analytics", api: free, trigger: free, analytics: full, refused: analytics, pool: "analytics"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			metrics, reader := newDBBackpressureMetricsHarness(t)
			srv := &Server{metrics: metrics, dbGates: newPoolGates(ServerDeps{
				Config:      &config.Config{DBBackpressureMaxWait: 20 * time.Millisecond},
				PoolStatter: tc.api, TriggerPoolStatter: tc.trigger, AnalyticsPoolStatter: tc.analytics,
			})}
			t.Cleanup(srv.dbGates.stop)
			handler := markTriggers(srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})))

			for path, method := range methods {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, nil))
				if path != tc.refused {
					assert.Equal(t, http.StatusNoContent, w.Code, path)
					continue
				}
				assert.Equal(t, http.StatusTooManyRequests, w.Code, path)
				assert.NotEmpty(t, w.Header().Get("Retry-After"))
			}

			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &collected))
			refusals := map[string]int64{}
			for _, scope := range collected.ScopeMetrics {
				for _, instrument := range scope.Metrics {
					sum, ok := instrument.Data.(metricdata.Sum[int64])
					if !ok || instrument.Name != "strait_db_backpressure_shed_total" {
						continue
					}
					for _, point := range sum.DataPoints {
						pool, _ := point.Attributes.Value(attribute.Key("pool"))
						refusals[pool.AsString()] += point.Value
					}
				}
			}
			assert.Equal(t, map[string]int64{tc.pool: 1}, refusals)
		})
	}
}

// The requests a pool admits follow its size, and none is refused below the threshold.
func TestDBAdmissionFollowsThePoolSize(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		conns       int32
		read, write float64
		reads       int
		writes      int
	}{
		{conns: 7, read: defaultReadOccupancy, write: defaultWriteOccupancy, reads: 6, writes: 7},
		{conns: 23, read: defaultReadOccupancy, write: defaultWriteOccupancy, reads: 20, writes: 21},
		{conns: 20, read: defaultReadOccupancy, write: defaultWriteOccupancy, reads: 17, writes: 18},
		{conns: 14, read: 1, write: 1, reads: 14, writes: 14},
		{conns: 1, read: defaultReadOccupancy, write: defaultWriteOccupancy, reads: 1, writes: 1},
	} {
		t.Run(fmt.Sprintf("DB-107 a pool of %d with shares %.2f and %.2f", tc.conns, tc.read, tc.write), func(t *testing.T) {
			t.Parallel()
			for class, want := range map[dbAdmissionClass]int{dbAdmissionRead: tc.reads, dbAdmissionWrite: tc.writes} {
				gate := newTestGate(tc.conns, tc.read, tc.write, 0)
				for range want {
					mustAcquire(t, gate, class)
				}
				_, verdict := gate.acquire(t.Context(), class)
				assert.False(t, verdict.Admitted, "%s number %d", class, want+1)
				assert.Equal(t, dbBackpressureReasonOccupancy, verdict.Reason)
			}
		})
	}
}
