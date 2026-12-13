package api

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/config"
	"strait/internal/store"
)

// poolGate admits the requests of one connection pool: the sampler sheds while the
// pool is slow to hand out connections, and the admission gate holds requests to
// the pool's size.
type poolGate struct {
	pool      store.PoolClass
	sampler   *poolBackpressureSampler
	admission *dbAdmissionGate
}

// poolGates is the gate of each pool that serves requests. Requests of one pool are
// never refused because another is full. A nil gate, for triggers or analytics,
// leaves those requests to the API pool's.
type poolGates struct {
	api, trigger, analytics *poolGate
}

// newPoolGates starts a gate for each pool deps names.
func newPoolGates(deps ServerDeps) poolGates {
	gates := poolGates{api: newPoolGate(store.PoolAPI, deps.PoolStatter, deps.Config)}
	if deps.TriggerPoolStatter != nil {
		gates.trigger = newPoolGate(store.PoolTrigger, deps.TriggerPoolStatter, deps.Config)
	}
	if deps.AnalyticsPoolStatter != nil {
		gates.analytics = newPoolGate(store.PoolAnalytics, deps.AnalyticsPoolStatter, deps.Config)
	}
	return gates
}

// poolShares is how much of a pool its reads and its writes may occupy. Every pool
// takes the same settings.
type poolShares struct{ read, write float64 }

const (
	defaultReadOccupancy  = 0.85
	defaultWriteOccupancy = 0.9
)

func newPoolShares(cfg *config.Config) poolShares {
	shares := poolShares{read: defaultReadOccupancy, write: defaultWriteOccupancy}
	if cfg != nil {
		shares.read = validOccupancy(cfg.DBBackpressureReadOccupancyThreshold, shares.read)
		shares.write = validOccupancy(cfg.DBBackpressureOccupancyThreshold, shares.write)
	}
	return shares
}

const (
	// analyticsMaxWait is how long an analytics read waits for a slot. A page sends several reads
	// at once to a pool of two or three connections, and a person waits for all of them.
	analyticsMaxWait = 2 * time.Second

	// analyticsMaxQueuePerSlot keeps the longer wait from gathering a pile of requests: it is what
	// one slot serves in analyticsMaxWait at a quarter of a second a read.
	analyticsMaxQueuePerSlot = 8
)

// poolGateWait is how long a request waits for a slot of pool. An operator who turned waiting off
// turned it off for every pool.
func poolGateWait(pool store.PoolClass, cfg *config.Config) time.Duration {
	if pool == store.PoolAnalytics && cfg.DBBackpressureMaxWait > 0 {
		return analyticsMaxWait
	}
	return cfg.DBBackpressureMaxWait
}

func newPoolGate(pool store.PoolClass, stats PoolStatter, cfg *config.Config) *poolGate {
	shares := newPoolShares(cfg)
	maxQueuePerSlot := dbAdmissionMaxQueuePerSlot
	if pool == store.PoolAnalytics {
		maxQueuePerSlot = analyticsMaxQueuePerSlot
	}
	gate := &poolGate{
		pool:    pool,
		sampler: newPoolBackpressureSampler(stats, cfg.DBBackpressureSampleInterval, cfg.DBBackpressureAcquireWaitThreshold),
		admission: newDBAdmissionGate(dbAdmissionConfig{
			Stats:           func() PoolBackpressureStats { return poolBackpressureStats(stats) },
			ReadThreshold:   shares.read,
			WriteThreshold:  shares.write,
			MaxWait:         poolGateWait(pool, cfg),
			MaxQueuePerSlot: maxQueuePerSlot,
		}),
	}
	gate.sampler.Start()
	return gate
}

// of returns the gate of the pool r runs on, or nil when none guards it.
func (g *poolGates) of(r *http.Request) *poolGate {
	switch {
	case g.trigger != nil && store.InTriggerContext(r.Context()):
		return g.trigger
	case g.analytics != nil && isAnalyticsRead(r):
		return g.analytics
	default:
		return g.api
	}
}

// isAnalyticsRead reports whether r is routed through readFromAnalyticsPool.
func isAnalyticsRead(r *http.Request) bool {
	return isReadMethod(r.Method) && strings.HasPrefix(r.URL.Path, "/v1/analytics/")
}

func (g *poolGates) stop() {
	for _, gate := range []*poolGate{g.api, g.trigger, g.analytics} {
		if gate != nil && gate.sampler != nil {
			gate.sampler.Stop()
		}
	}
}

func validOccupancy(value, fallback float64) float64 {
	if value <= 0 || value > 1 {
		return fallback
	}
	return value
}

func (s *Server) dbBackpressure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gate := s.dbGates.of(r)
		if isOperationalHealthPath(r.URL.Path) || gate == nil {
			next.ServeHTTP(w, r)
			return
		}
		class := dbAdmissionClassOf(r)
		if gate.sampler != nil && gate.sampler.Shedding() {
			// The pool is already slow to hand out connections, so waiting in
			// line would only add to it.
			s.shedForDatabase(w, r, gate.pool, class, dbAdmissionVerdict{
				Reason:            dbBackpressureReasonAcquireWait,
				RetryAfterSeconds: gate.admission.retryAfter(class),
			})
			return
		}
		ticket, verdict := gate.admission.acquire(r.Context(), class)
		s.recordDBAdmission(r.Context(), gate.pool, class, verdict)
		if !verdict.Admitted {
			if verdict.Reason == dbBackpressureReasonCanceled {
				return
			}
			s.shedForDatabase(w, r, gate.pool, class, verdict)
			return
		}
		defer ticket.Release()
		next.ServeHTTP(&dbAdmissionWriter{ResponseWriter: w, ticket: ticket}, r)
	})
}

func (s *Server) shedForDatabase(w http.ResponseWriter, r *http.Request, pool store.PoolClass, class dbAdmissionClass, verdict dbAdmissionVerdict) {
	if s.metrics != nil && s.metrics.DBBackpressureShed != nil {
		s.metrics.DBBackpressureShed.Add(r.Context(), 1, metric.WithAttributes(
			attribute.String(fieldReason, string(verdict.Reason)),
			attribute.String("class", class.String()),
			attribute.String("pool", string(pool)),
		))
	}
	retryAfter := max(verdict.RetryAfterSeconds, 1)
	w.Header().Set(headerRetryAfter, strconv.Itoa(retryAfter))
	respondError(w, r, http.StatusTooManyRequests, APIError{
		Code:    ErrorCodeRateLimited,
		Message: "database admission control throttled",
		Details: []string{
			"retry_after_seconds=" + strconv.Itoa(retryAfter),
		},
	})
}

func (s *Server) recordDBAdmission(ctx context.Context, pool store.PoolClass, class dbAdmissionClass, verdict dbAdmissionVerdict) {
	if s.metrics == nil || verdict.Reason == dbBackpressureReasonCanceled {
		return
	}
	classAttr, poolAttr := attribute.String("class", class.String()), attribute.String("pool", string(pool))
	if verdict.Waited > 0 && s.metrics.DBAdmissionWait != nil {
		outcome := "shed"
		if verdict.Admitted {
			outcome = "admitted"
		}
		s.metrics.DBAdmissionWait.Record(ctx, verdict.Waited.Seconds(),
			metric.WithAttributes(classAttr, poolAttr, attribute.String("outcome", outcome)))
	}
	if verdict.Waited > 0 && s.metrics.DBAdmissionQueueDepth != nil {
		s.metrics.DBAdmissionQueueDepth.Record(ctx, int64(verdict.QueueDepth), metric.WithAttributes(classAttr, poolAttr))
	}
}
