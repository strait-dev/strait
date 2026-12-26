package rest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const gateUUID = "0198c7e2-6f5a-7c3d-9b1e-2f4a6c8e0d11"

var (
	gateJobID      = public(domain.IDPrefixJob, gateUUID)
	gateWorkflowID = public(domain.IDPrefixWorkflow, gateUUID)
)

func TestUsesTriggerPool(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/v2/jobs/" + gateJobID + "/trigger", true},
		// No job has this id, so the request is refused before it creates anything.
		{http.MethodPost, "/v2/jobs/job-1/trigger", false},
		{http.MethodPost, "/v2/jobs/" + gateJobID + "/bulk-trigger", true},
		{http.MethodPost, "/v2/jobs/" + gateUUID + "/trigger", false},
		{http.MethodPost, "/v2/pipelines/wf-1/trigger", true},
		{http.MethodPost, "/v2/workflows/" + gateWorkflowID + "/trigger", true},
		// A slug names no workflow.
		{http.MethodPost, "/v2/workflows/order-flow/trigger", false},
		{http.MethodPost, "/v2/workflows/register", false},
		{http.MethodGet, "/v2/workflows/order-flow", false},
		{http.MethodGet, "/v2/workflows/order-flow/trigger", false},
		{http.MethodPost, "/v2/events", true},
		{http.MethodPost, "/v2/events", true},
		{http.MethodPost, "/v2/events", true},
		{http.MethodPost, "/v2/waits/purge", false},
		{http.MethodGet, "/v2/waits/order-1", false},
		{http.MethodGet, "/v2/jobs/job-1/trigger", false},
		{http.MethodPost, "/v2/jobs", false},
		{http.MethodPost, "/v2/pipelines/wf-1/clone", false},
		{http.MethodGet, "/v2/runs/run-1", false},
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

// A workflow trigger is admitted by the gate of the trigger pool when the server has one, and by the gate of the API
// pool when it has none, as a job trigger is.
func TestWorkflowTriggerTakesTheTriggerGate_DB171(t *testing.T) {
	t.Parallel()

	workflowTrigger := "/v2/workflows/" + gateWorkflowID + "/trigger"
	full, free := newMockPoolStatter(10, 10), newMockPoolStatter(0, 10)
	for _, tc := range []struct {
		name         string
		api, trigger PoolStatter
		want         int
	}{
		{name: "DB-104 with a trigger pool a full trigger pool refuses a workflow trigger", api: free, trigger: full, want: http.StatusTooManyRequests},
		{name: "DB-104 with a trigger pool a full API pool leaves a workflow trigger working", api: full, trigger: free, want: http.StatusNoContent},
		{name: "DB-104 without a trigger pool a workflow trigger is admitted by the API pool", api: full, want: http.StatusTooManyRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			metrics, _ := newDBBackpressureMetricsHarness(t)
			deps := ServerDeps{Config: &config.Config{DBBackpressureMaxWait: 20 * time.Millisecond}, PoolStatter: tc.api}
			if tc.trigger != nil {
				deps.TriggerPoolStatter = tc.trigger
			}
			srv := &Server{metrics: metrics, dbGates: newPoolGates(t.Context(), deps)}
			t.Cleanup(srv.dbGates.stop)
			handler := markTriggers(srv.dbBackpressure(readsTheDatabase(srv)))
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, workflowTrigger, nil))
			assert.Equal(t, tc.want, w.Code)
		})
	}
}

// readsTheDatabase is a handler that needs a connection, as every route but the health checks does: a trigger takes
// its slot here, with its first statement, and any other request has one by now.
func readsTheDatabase(srv *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, err := dbSlotFrom(r.Context()).take(r.Context()); err != nil {
			refuseWithoutConnection(srv, w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// Each pool that serves requests refuses only its own.
func TestDBBackpressureRefusesOnlyTheFullPool(t *testing.T) {
	t.Parallel()

	trigger := "/v2/jobs/" + gateJobID + "/trigger"
	const (
		read      = "/v2/jobs"
		analytics = "/v2/analytics/performance"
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
			srv := &Server{metrics: metrics, dbGates: newPoolGates(t.Context(), ServerDeps{
				Config:      &config.Config{DBBackpressureMaxWait: 20 * time.Millisecond},
				PoolStatter: tc.api, TriggerPoolStatter: tc.trigger, AnalyticsPoolStatter: tc.analytics,
			})}
			t.Cleanup(srv.dbGates.stop)
			handler := markTriggers(srv.dbBackpressure(readsTheDatabase(srv)))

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

// analyticsLoad serves requests for a path together on the analytics pool the plan of a process
// gives it. Each read holds a connection of that pool for readTime.
func analyticsLoad(t *testing.T, mode string, conns int32, path string, requests int, readTime time.Duration) (answers []*httptest.ResponseRecorder, waited []time.Duration) {
	t.Helper()
	cfg := &config.Config{
		Mode: mode, DBMaxConns: conns, DBBackpressureMaxWait: 75 * time.Millisecond,
	}
	plan := store.PlanPools(cfg)
	apiPool, pool := newMockPoolStatter(0, 1), newMockPoolStatter(0, plan.Size(store.PoolAnalytics))
	srv := &Server{dbGates: newPoolGates(t.Context(), ServerDeps{Config: cfg, PoolStatter: apiPool, AnalyticsPoolStatter: pool})}
	defer srv.dbGates.stop()
	handler := srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stats := apiPool
		if isAnalyticsRead(r) {
			stats = pool
		}
		stats.acquired.Add(1)
		time.Sleep(readTime)
		stats.acquired.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))

	answers, waited = make([]*httptest.ResponseRecorder, requests), make([]time.Duration, requests)
	var wg sync.WaitGroup
	for i := range requests {
		answers[i] = httptest.NewRecorder()
		wg.Go(func() {
			started := time.Now()
			handler.ServeHTTP(answers[i], httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
			waited[i] = time.Since(started)
		})
	}
	wg.Wait()
	return answers, waited
}

// The analytics page sends three reads at once, and the pool holds two or three connections.
func TestAnalyticsReadsOfAPageWaitTheirTurn(t *testing.T) {
	t.Parallel()

	const (
		analytics = "/v2/analytics/performance"
		readTime  = 250 * time.Millisecond
	)
	for _, budget := range []struct {
		mode  string
		conns int32
	}{{config.ModeAPI, 25}, {config.ModeAll, 50}} {
		name := fmt.Sprintf("%s with %d connections", budget.mode, budget.conns)
		for _, users := range []int{1, 2} {
			t.Run(fmt.Sprintf("DB-167 %d users lose no panel, %s", users, name), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					answers, _ := analyticsLoad(t, budget.mode, budget.conns, analytics, 3*users, readTime)
					for _, w := range answers {
						assert.Equal(t, http.StatusOK, w.Code)
					}
				})
			})
		}

		t.Run("DB-167 a burst of quick reads is served, "+name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				answers, _ := analyticsLoad(t, budget.mode, budget.conns, analytics, 30, 5*time.Millisecond)
				for _, w := range answers {
					assert.Equal(t, http.StatusOK, w.Code)
				}
			})
		})

		t.Run("DB-168 a flood is refused, "+name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				answers, waited := analyticsLoad(t, budget.mode, budget.conns, analytics, 500, readTime)
				served := 0
				for i, w := range answers {
					if w.Code == http.StatusOK {
						served++
						continue
					}
					assert.Equal(t, http.StatusTooManyRequests, w.Code)
					assert.NotEmpty(t, w.Header().Get("Retry-After"))
					assert.LessOrEqual(t, waited[i], analyticsMaxWait)
				}
				assert.GreaterOrEqual(t, served, 6)
				assert.LessOrEqual(t, served, 3*(1+dbAdmissionMaxQueuePerSlot), "the line is bounded")
			})
		})
	}

	t.Run("DB-168 the other gates keep their short wait", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			answers, waited := analyticsLoad(t, config.ModeAPI, 25, "/v2/jobs", 2, readTime)
			refused := 0
			for i, w := range answers {
				if w.Code == http.StatusTooManyRequests {
					refused++
					assert.Equal(t, 75*time.Millisecond, waited[i])
				}
			}
			assert.Equal(t, 1, refused)
		})
	})
}

func TestAnalyticsWaitFollowsAnOperatorWhoTurnedWaitingOff(t *testing.T) {
	t.Parallel()

	assert.Zero(t, poolGateWait(store.PoolAnalytics, &config.Config{}))
	assert.Equal(t, analyticsMaxWait, poolGateWait(store.PoolAnalytics, &config.Config{DBBackpressureMaxWait: time.Millisecond}))
	assert.Equal(t, time.Millisecond, poolGateWait(store.PoolAPI, &config.Config{DBBackpressureMaxWait: time.Millisecond}))
}

// A step save is admitted at the door as every write is, and gives its slot back while it waits for the group
// commit of the Saver, which holds its own connection. Any other write keeps its slot to the end.
func TestWorkflowStepSaveGivesItsSlotBack(t *testing.T) {
	t.Parallel()

	const save = "/v2/sdk/runs/run_01m9zdc7wpe9pvgk6vjgektsrq/steps"
	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, save, true},
		{http.MethodGet, save, false},
		{http.MethodPost, "/v2/sdk/runs//steps", false},
		{http.MethodPost, "/v2/sdk/runs/run-1/steps/extra", false},
		{http.MethodPost, "/v2/sdk/runs/run-1/a/steps", false},
		{http.MethodPost, "/v2/runs/run-1/steps", false},
		{http.MethodPost, "/v2/sdk/runs/run-1/complete", false},
	} {
		t.Run(fmt.Sprintf("DB-170 %s %s is a step save: %t", tc.method, tc.path, tc.want), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, isWorkflowStepSave(httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)))
		})
	}

	// served starts a request to path on a pool of one connection and keeps its handler running while it serves
	// a second write beside it, and returns the code of that second write.
	served := func(t *testing.T, path string) (second int) {
		t.Helper()
		srv := &Server{dbGates: newPoolGates(t.Context(), ServerDeps{
			Config:      &config.Config{DBBackpressureMaxWait: 20 * time.Millisecond},
			PoolStatter: newMockPoolStatter(0, 1),
		})}
		t.Cleanup(srv.dbGates.stop)
		inside, release := make(chan struct{}), make(chan struct{})
		handler := srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == path {
				close(inside)
				<-release
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		first := httptest.NewRecorder()
		var wg sync.WaitGroup
		wg.Go(func() {
			handler.ServeHTTP(first, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil))
		})
		<-inside
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil))
		close(release)
		wg.Wait()
		assert.Equal(t, http.StatusNoContent, first.Code)
		return w.Code
	}

	t.Run("DB-170 a write beside a step save that waits is admitted", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, http.StatusNoContent, served(t, save))
	})

	t.Run("DB-170 a write beside another write that runs waits for its slot and is refused", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, http.StatusTooManyRequests, served(t, "/v2/jobs/"+gateJobID+"/cancel"))
	})

	t.Run("DB-170 a full pool still refuses a step save", func(t *testing.T) {
		t.Parallel()
		srv := &Server{dbGates: newPoolGates(t.Context(), ServerDeps{
			Config:      &config.Config{DBBackpressureMaxWait: 20 * time.Millisecond},
			PoolStatter: newMockPoolStatter(1, 1),
		})}
		t.Cleanup(srv.dbGates.stop)
		ran := false
		w := httptest.NewRecorder()
		srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			ran = true
			w.WriteHeader(http.StatusNoContent)
		})).ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, save, nil))
		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.False(t, ran)
	})
}

// REST-115: a burst from one client waits for its turn. With the default wait, the trigger pool of a default process
// refuses none of 200 requests at once, though it serves only about ten of them together.
func TestABurstWaitsForItsTurn_REST115(t *testing.T) {
	t.Parallel()
	const requests, hold = 200, 10 * time.Millisecond
	setting, ok := reflect.TypeFor[config.Config]().FieldByName("DBBackpressureMaxWait")
	require.True(t, ok)
	wait, err := time.ParseDuration(setting.Tag.Get("default"))
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		cfg := &config.Config{Mode: "all", DBMaxConns: 50, DBBackpressureMaxWait: wait}
		pool := newMockPoolStatter(0, store.PlanPools(cfg).Size(store.PoolTrigger))
		gate := newPoolGate(t.Context(), store.PoolTrigger, pool, cfg)
		defer gate.sampler.Stop()

		var refused atomic.Int32
		burst := tasks.New(t)
		for range requests {
			burst.Go(func() {
				ticket, verdict := gate.admission.acquire(t.Context(), dbAdmissionWrite)
				if !verdict.Admitted {
					refused.Add(1)
					return
				}
				pool.acquired.Add(1)
				time.Sleep(hold)
				pool.acquired.Add(-1)
				ticket.Release()
			})
		}
		burst.Wait()
		assert.Zero(t, refused.Load())
	})
}
