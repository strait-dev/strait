package rest

import (
	"context"
	"errors"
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

// newPoolGates starts a gate for each pool deps names. ctx bounds their samplers.
func newPoolGates(ctx context.Context, deps ServerDeps) poolGates {
	gates := poolGates{api: newPoolGate(ctx, store.PoolAPI, deps.PoolStatter, deps.Config)}
	if deps.TriggerPoolStatter != nil {
		gates.trigger = newPoolGate(ctx, store.PoolTrigger, deps.TriggerPoolStatter, deps.Config)
	}
	if deps.AnalyticsPoolStatter != nil {
		gates.analytics = newPoolGate(ctx, store.PoolAnalytics, deps.AnalyticsPoolStatter, deps.Config)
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

// analyticsMaxWait is how long an analytics read waits for a slot. A page sends several reads
// at once to a pool of two or three connections, and a person waits for all of them. The line is as
// long as that of any pool: slow reads are refused sooner, by the time the line needs to drain.
const analyticsMaxWait = 2 * time.Second

// poolGateWait is how long a request waits for a slot of pool. An operator who turned waiting off
// turned it off for every pool.
func poolGateWait(pool store.PoolClass, cfg *config.Config) time.Duration {
	if pool == store.PoolAnalytics && cfg.DBBackpressureMaxWait > 0 {
		return analyticsMaxWait
	}
	return cfg.DBBackpressureMaxWait
}

func newPoolGate(ctx context.Context, pool store.PoolClass, stats PoolStatter, cfg *config.Config) *poolGate {
	shares := newPoolShares(cfg)
	gate := &poolGate{
		pool:    pool,
		sampler: newPoolBackpressureSampler(stats, cfg.DBBackpressureSampleInterval, cfg.DBBackpressureAcquireWaitThreshold),
		admission: newDBAdmissionGate(dbAdmissionConfig{
			Stats:           func() PoolBackpressureStats { return poolBackpressureStats(stats) },
			ReadThreshold:   shares.read,
			WriteThreshold:  shares.write,
			MaxWait:         poolGateWait(pool, cfg),
			MaxQueuePerSlot: dbAdmissionMaxQueuePerSlot,
		}),
	}
	gate.sampler.Start(ctx)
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

// isWorkflowStepSave reports whether r saves steps of a workflow call: POST /v2/sdk/runs/{run_id}/steps.
func isWorkflowStepSave(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	run, ok := strings.CutPrefix(r.URL.Path, "/v2/sdk/runs/")
	if !ok {
		return false
	}
	run, ok = strings.CutSuffix(run, "/steps")
	return ok && run != "" && !strings.Contains(run, "/")
}

// isAnalyticsRead reports whether r is routed through readFromAnalyticsPool.
func isAnalyticsRead(r *http.Request) bool {
	return isReadMethod(r.Method) && strings.HasPrefix(r.URL.Path, "/v2/analytics/")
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
		slot := &dbSlot{gate: gate, class: class, record: func(ctx context.Context, verdict dbAdmissionVerdict) {
			s.recordDBAdmission(ctx, gate.pool, class, verdict)
		}}
		defer slot.leave()
		if err := slot.admit(r); err != nil {
			if shed, ok := errors.AsType[*dbShedError](err); ok {
				s.shedForDatabase(w, r, shed.pool, shed.class, shed.verdict)
			}
			// Any other error is a caller that is gone.
			return
		}
		if isWorkflowStepSave(r) {
			// A step save waits in the group commit of the Saver, whose one statement at a time holds one
			// connection for a whole group and whose queue is bounded per project. A slot held through that wait
			// would cap the saves at the slots of the pool, not at the database. The save was admitted above, so
			// a full pool still refuses it; its slot goes back at once.
			slot.leave()
		}
		next.ServeHTTP(&dbAdmissionWriter{ResponseWriter: w, slot: slot},
			r.WithContext(context.WithValue(r.Context(), dbSlotContextKey{}, slot)))
	})
}

// admit lets a request in before its handler runs, or returns why not.
func (s *dbSlot) admit(r *http.Request) error {
	if !store.InTriggerContext(r.Context()) {
		_, err := s.take(r.Context())
		return err
	}
	// A trigger that the line has no room for is refused here, before it costs anything. The others
	// authenticate and are counted by the rate limits without a slot, because the caches answer both, and
	// stand in line once, with their first statement.
	if refusal, refused := s.gate.admission.look(s.class); refused {
		return &dbShedError{pool: s.gate.pool, class: s.class, verdict: refusal}
	}
	return nil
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
