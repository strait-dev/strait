package queue

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/store"
)

// HealthSampler periodically queries pg_stat_user_tables and publishes
// live/dead tuple counts and the HOT update ratio of the run tables. It also samples
// the oldest queued row age so the dashboard has a direct signal for
// backlog growth.
//
// It is safe to run multiple samplers per process (tests often do) but in
// production one is enough: the query cost is low and it does not take
// locks.
type HealthSampler struct {
	db       store.DBTX
	interval time.Duration
	metrics  *QueueMetrics
	logger   *slog.Logger

	iterations           atomic.Int64
	pgstatindexAvailable atomic.Int32
}

const defaultHealthSampleInterval = 30 * time.Second

// NewHealthSampler builds a sampler using the shared queue metrics singleton.
// interval <= 0 defaults to 30s.
func NewHealthSampler(db store.DBTX, interval time.Duration, logger *slog.Logger) (*HealthSampler, error) {
	if interval <= 0 {
		interval = defaultHealthSampleInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	m, err := Metrics()
	if err != nil {
		return nil, err
	}
	return &HealthSampler{db: db, interval: interval, metrics: m, logger: logger}, nil
}

// Run blocks until ctx is cancelled, sampling every interval. The first
// sample runs immediately so tests do not have to wait a full interval.
func (h *HealthSampler) Run(ctx context.Context) {
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()
	h.SampleOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.SampleOnce(ctx)
		}
	}
}

// Iterations returns the number of completed sample iterations. Exposed for
// tests.
func (h *HealthSampler) Iterations() int64 { return h.iterations.Load() }

// SampleOnce runs a single sample iteration. It catches panics so a
// malformed pg_stat_user_tables row (or a dropped partition mid-query)
// cannot crash the service.
func (h *HealthSampler) SampleOnce(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			h.logger.WarnContext(ctx, "queue health sampler panic recovered", "panic", r)
			h.sampleFailed(ctx, "iteration", "panic", nil)
		}
		h.iterations.Add(1)
	}()

	h.samplePartitions(ctx)
	h.sampleOldestQueued(ctx)
	h.sampleQueueDepthByStatus(ctx)
	h.sampleParkedRuns(ctx)
	h.sampleTickLag(ctx)
	h.sampleIndexHealth(ctx)
}

// sampleFailed logs a sampler failure and counts it. Gauges keep their last
// value when a sample fails, so the counter makes stale dashboards visible.
func (h *HealthSampler) sampleFailed(ctx context.Context, sample, stage string, err error) {
	attrs := []any{"sample", sample, "stage", stage}
	if err != nil {
		attrs = append(attrs, "error", err)
	}
	h.logger.DebugContext(ctx, "queue health sample failed", attrs...)
	if h.metrics != nil && h.metrics.HealthSampleFailures != nil {
		h.metrics.HealthSampleFailures.Add(ctx, 1, metric.WithAttributes(
			attribute.String("sample", sample),
			attribute.String("stage", stage),
		))
	}
}

func (h *HealthSampler) sampleParkedRuns(ctx context.Context) {
	var limit, gate int64
	if err := h.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE gate IS NULL), count(gate)
		FROM run_parked WHERE released_at IS NULL`).Scan(&limit, &gate); err != nil {
		h.sampleFailed(ctx, "parked_runs", "query", err)
		return
	}
	h.metrics.ParkedRuns.Record(ctx, limit, metric.WithAttributes(attribute.String("reason", parkedByLimit)))
	h.metrics.ParkedRuns.Record(ctx, gate, metric.WithAttributes(attribute.String("reason", parkedByGate)))
}

// sampleTickLag records how long the queue that waits longest has been without a tick. The
// ticker leader ticks an idle queue once a minute (ticker_idle_period), so more than that says
// that nobody runs the background of the ready-event log: returned events are not redelivered
// and the event tables do not rotate. Claims go on, because each forces its own tick.
func (h *HealthSampler) sampleTickLag(ctx context.Context) {
	var lag float64
	if err := h.db.QueryRow(ctx, `
		SELECT COALESCE(max(EXTRACT(EPOCH FROM now() - last.tick_time)), 0)
		FROM pgque.queue q
		CROSS JOIN LATERAL (
			SELECT t.tick_time FROM pgque.tick t
			WHERE t.tick_queue = q.queue_id ORDER BY t.tick_id DESC LIMIT 1
		) last
		WHERE NOT q.queue_ticker_paused`).Scan(&lag); err != nil {
		h.sampleFailed(ctx, "tick_lag", "query", err)
		return
	}
	h.metrics.PgQueTickLag.Record(ctx, max(lag, 0))
}

func (h *HealthSampler) samplePartitions(ctx context.Context) {
	const q = `
SELECT
  relname,
  COALESCE(n_live_tup, 0)          AS live_tup,
  COALESCE(n_dead_tup, 0)          AS dead_tup,
  COALESCE(n_tup_upd, 0)           AS upd,
  COALESCE(n_tup_hot_upd, 0)       AS hot_upd
FROM pg_stat_user_tables
WHERE relname IN ('runs', 'run_attempts', 'run_slots', 'run_parked', 'run_events')
`
	rows, err := h.db.Query(ctx, q)
	if err != nil {
		h.sampleFailed(ctx, "partitions", "query", err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var s PartitionStats
		if err := rows.Scan(&s.Relname, &s.LiveTuples, &s.DeadTuples, &s.TotalUpdates, &s.HotUpdates); err != nil {
			h.sampleFailed(ctx, "partitions", "scan", err)
			continue
		}
		total := s.LiveTuples + s.DeadTuples
		if total > 0 {
			s.DeadTupleRatio = float64(s.DeadTuples) / float64(total)
		}
		h.metrics.RecordPartitionStats(ctx, s.Relname, s)
	}
	if err := rows.Err(); err != nil {
		h.sampleFailed(ctx, "partitions", "rows", err)
	}
}

func (h *HealthSampler) sampleQueueDepthByStatus(ctx context.Context) {
	// Queued and running runs share an index_state, so the queued are the active less the running.
	// Every state has a row, with or without runs: a gauge keeps its last value, so a state left out
	// would go on reporting the runs it had.
	//
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	const q = `
WITH running AS (SELECT count(*) AS runs FROM ` + store.RunningRunsSQL + `),
unfinished AS (
	SELECT count(*) FILTER (WHERE index_state = 'active') AS active,
	       count(*) FILTER (WHERE index_state = 'scheduled') AS scheduled,
	       count(*) FILTER (WHERE index_state = 'waiting') AS waiting
	FROM runs WHERE index_state IN ('active', 'scheduled', 'waiting')
)
SELECT 'queued' AS state, GREATEST(unfinished.active - running.runs, 0) AS runs FROM unfinished, running
UNION ALL
SELECT 'running', runs FROM running
UNION ALL
SELECT 'scheduled', scheduled FROM unfinished
UNION ALL
SELECT 'waiting', waiting FROM unfinished
UNION ALL
SELECT 'dead_letter', count(*) FROM runs r WHERE ` + store.DeadLetterQueuedSQL + `
`
	rows, err := h.db.Query(ctx, q)
	if err != nil {
		h.sampleFailed(ctx, "queue_depth_by_status", "query", err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			h.sampleFailed(ctx, "queue_depth_by_status", "scan", err)
			continue
		}
		h.metrics.QueueDepthByStatus.Record(ctx, count,
			metric.WithAttributes(attribute.String("status", status)))
	}
	if err := rows.Err(); err != nil {
		h.sampleFailed(ctx, "queue_depth_by_status", "rows", err)
	}
}

// OldestReadyRunSQL reads the seconds that the run that is ready the longest has waited for a
// claim. A run is ready since it was queued, became due or got room at its limit, whichever was
// last. A run held by its retry delay or by the limit of its job waits on purpose and is left out.
//
// run-kinds: job, workflow, agent, external. It finds runs by index_state.
const OldestReadyRunSQL = `
SELECT COALESCE(EXTRACT(EPOCH FROM (now() - min(GREATEST(r.queued_at, r.next_retry_at, p.released_at)))), 0)
FROM runs r
LEFT JOIN run_parked p ON p.run_id = r.id AND p.ready_generation = r.ready_generation
WHERE r.state = 'queued' AND r.index_state = 'active'
  AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())
  AND (p.run_id IS NULL OR p.released_at IS NOT NULL)`

func (h *HealthSampler) sampleOldestQueued(ctx context.Context) {
	var age float64
	if err := h.db.QueryRow(ctx, OldestReadyRunSQL).Scan(&age); err != nil {
		h.sampleFailed(ctx, "oldest_queued", "query", err)
		return
	}
	h.metrics.OldestQueuedAge.Record(ctx, age)
}

func (h *HealthSampler) sampleIndexHealth(ctx context.Context) {
	if !h.hasPgstatindex(ctx) {
		return
	}

	// pgstatindex requires the pgstattuple extension. When the extension
	// is not installed (common on managed Postgres without explicit
	// CREATE EXTENSION), hasPgstatindex skips this query so Postgres does
	// not log an ERROR for every sampler tick.
	const q = `SELECT COALESCE(dead_items, 0) FROM pgstatindex('idx_runs_live'::regclass)`
	var deadItems int64
	if err := h.db.QueryRow(ctx, q).Scan(&deadItems); err != nil {
		h.sampleFailed(ctx, "index_health", "query", err)
		return
	}
	h.metrics.IndexDeadItems.Record(ctx, deadItems)
}

func (h *HealthSampler) hasPgstatindex(ctx context.Context) bool {
	if cached := h.pgstatindexAvailable.Load(); cached != 0 {
		return cached > 0
	}

	const q = `SELECT to_regprocedure('pgstatindex(regclass)') IS NOT NULL`
	var available bool
	if err := h.db.QueryRow(ctx, q).Scan(&available); err != nil {
		h.sampleFailed(ctx, "index_health", "probe", err)
		return false
	}
	if available {
		h.pgstatindexAvailable.Store(1)
		return true
	}
	h.pgstatindexAvailable.Store(-1)
	return false
}
