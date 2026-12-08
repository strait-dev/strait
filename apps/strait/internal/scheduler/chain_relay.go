package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/store"

	"github.com/sourcegraph/conc/pool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ChainRelay starts the chain of a run that ended and whose process did not start it. The statement
// that ends a run with a chained job or workflow writes a run_chains row in the same transaction;
// the process that ended the run starts the chain and deletes the row, and this relay starts the
// chain of every row that outlived its grace period. A start claims the key chain:<run id>, so a
// chain that the process had started before it died is not started a second time.
// specs/job-chain models it.

// chainRelayAdvisoryLockID keeps one relay claiming at a time across replicas.
// 0x5374636861696E72 = "Stchainr".
const chainRelayAdvisoryLockID int64 = 0x5374636861696E72

const (
	// DefaultChainRelayInterval is how often the relay looks for a chain that was not started.
	DefaultChainRelayInterval = 5 * time.Second
	defaultChainRelayBatch    = 50
	// defaultChainRelayLease holds a claimed row against a second claim while it is started. It is
	// longer than the time one start may take.
	defaultChainRelayLease = 2 * time.Minute
	// DefaultChainRelayAttempts is how many claims a row gets before it is given up on.
	DefaultChainRelayAttempts = 10
	chainRelayBackoffBase     = 10 * time.Second
	chainRelayBackoffMax      = 5 * time.Minute
	chainRelayParallelism     = 4
)

// ChainStarter starts the chain of the run with this id and deletes the run's record of it.
type ChainStarter interface {
	ChainRun(ctx context.Context, runID string) error
}

// ChainRelayStore is the part of the store the relay reads and writes.
type ChainRelayStore interface {
	ClaimRunChains(ctx context.Context, system store.SystemScope, limit int, lease time.Duration) ([]store.RunChain, error)
	RetryRunChain(ctx context.Context, system store.SystemScope, runID string, backoff time.Duration, reason string, maxAttempts int) (bool, error)
	RunChainStats(ctx context.Context, system store.SystemScope) (store.RunChainStats, error)
}

// ChainRelayConfig tunes the relay. A zero field takes its default.
type ChainRelayConfig struct {
	Interval    time.Duration
	BatchSize   int
	Lease       time.Duration
	MaxAttempts int
	// Locker elects the one relay that claims at a time. Nil means no election.
	Locker AdvisoryLocker
	Logger *slog.Logger
}

// ChainRelay is the loop that starts the chains nobody started.
type ChainRelay struct {
	store   ChainRelayStore
	starter ChainStarter
	cfg     ChainRelayConfig
	logger  *slog.Logger
	system  store.SystemScope
}

// NewChainRelay returns a relay that claims from s and starts chains with starter.
func NewChainRelay(s ChainRelayStore, starter ChainStarter, cfg ChainRelayConfig) *ChainRelay {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultChainRelayInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultChainRelayBatch
	}
	if cfg.Lease <= 0 {
		cfg.Lease = defaultChainRelayLease
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = DefaultChainRelayAttempts
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &ChainRelay{store: s, starter: starter, cfg: cfg, logger: logger, system: store.NewSystemScope("chain-relay")}
}

// Run blocks until ctx ends.
func (r *ChainRelay) Run(ctx context.Context) {
	loop := NewMaintenanceLoop("chain_relay", r.cfg.Interval, r.logger, func(loopCtx context.Context) {
		if err := r.RunOnce(loopCtx); err != nil {
			r.logger.Error("chain relay pass failed", "error", err)
		}
	})
	loop.Run(ctx)
}

// RunOnce claims the rows that are due and starts their chains. A pass that does not hold the
// election starts nothing. Every node reports the backlog, elected or not: a gauge keeps the last
// value its process wrote, so a node that stopped leading would otherwise go on reporting the
// backlog it last saw and hold an alert open after the new leader cleared it.
func (r *ChainRelay) RunOnce(ctx context.Context) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "scheduler.ChainRelay.RunOnce")
	defer span.End()

	_, err := runWithOptionalAdvisoryLock(ctx, r.cfg.Locker, chainRelayAdvisoryLockID, r.pass)
	stats, statsErr := r.store.RunChainStats(ctx, r.system)
	if statsErr != nil {
		return errors.Join(err, fmt.Errorf("read run chain backlog: %w", statsErr))
	}
	chainRelayMetrics.record(ctx, stats)
	return err
}

func (r *ChainRelay) pass(ctx context.Context) error {
	claimed, err := r.store.ClaimRunChains(ctx, r.system, r.cfg.BatchSize, r.cfg.Lease)
	if err != nil {
		return fmt.Errorf("claim run chains: %w", err)
	}
	var errs []error
	if len(claimed) > 0 {
		workers := pool.New().WithMaxGoroutines(chainRelayParallelism).WithContext(ctx)
		for _, chain := range claimed {
			workers.Go(func(ctx context.Context) error {
				r.start(ctx, chain)
				return nil
			})
		}
		if err := workers.Wait(); err != nil {
			errs = append(errs, err)
		}
		schedulerMetrics.swept.Add(ctx, int64(len(claimed)), metric.WithAttributes(
			attribute.String("loop", "chain_relay"), attribute.String("kind", "chains")))
	}
	return errors.Join(errs...)
}

// start starts one chain. A start that fails goes back to the table with a backoff, so a project that
// is over a limit or an engine that is down does not make the relay spin on it.
func (r *ChainRelay) start(ctx context.Context, chain store.RunChain) {
	// The start reads the run, the project and the target under the record's own
	// project, so row level security shows it what the inline path would have seen
	// and nothing of any other project.
	err := r.starter.ChainRun(store.ProjectScopedContext(ctx, chain.ProjectID), chain.RunID)
	if err == nil {
		chainRelayMetrics.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "started")))
		chainRelayMetrics.lag.Record(ctx, time.Since(chain.CreatedAt).Seconds())
		return
	}
	backoff := min(chainRelayBackoffBase<<min(chain.Attempts-1, 10), chainRelayBackoffMax)
	// The reason is a class of failure: an error text can repeat a payload or a URL with credentials.
	gaveUp, retryErr := r.store.RetryRunChain(ctx, r.system, chain.RunID, backoff, "start_failed", r.cfg.MaxAttempts)
	switch {
	case retryErr != nil:
		r.logger.Error("chain relay could not release a record", "run_id", chain.RunID, "error", retryErr)
	case gaveUp:
		chainRelayMetrics.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "given_up")))
		r.logger.Error("chain relay gave up on a chain", "run_id", chain.RunID, "project_id", chain.ProjectID,
			"attempts", chain.Attempts, "error", err)
	default:
		chainRelayMetrics.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "retried")))
		r.logger.Warn("chain relay could not start a chain", "run_id", chain.RunID, "project_id", chain.ProjectID,
			"attempts", chain.Attempts, "retry_in", backoff, "error", err)
	}
}

type chainRelayRuntimeMetrics struct {
	outcomes metric.Int64Counter
	lag      metric.Float64Histogram
	pending  metric.Int64Gauge
	failed   metric.Int64Gauge
	oldest   metric.Float64Gauge
}

var chainRelayMetrics = newChainRelayMetrics()

func newChainRelayMetrics() chainRelayRuntimeMetrics {
	meter := otel.Meter("strait/scheduler")
	outcomes, _ := meter.Int64Counter(
		"strait_scheduler_chain_relay_runs_total",
		metric.WithDescription("Chains the relay handled, by outcome: started, retried or given_up"),
		metric.WithUnit("1"),
	)
	lag, _ := meter.Float64Histogram(
		"strait_scheduler_chain_relay_lag_seconds",
		metric.WithDescription("Time from the end of a run to the relay starting its chain"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(1, 5, 15, 30, 60, 300, 900, 3600),
	)
	pending, _ := meter.Int64Gauge(
		"strait_scheduler_chain_relay_pending",
		metric.WithDescription("Runs whose chain has not been started or confirmed"),
	)
	failed, _ := meter.Int64Gauge(
		"strait_scheduler_chain_relay_failed",
		metric.WithDescription("Runs whose chain the relay gave up on"),
	)
	oldest, _ := meter.Float64Gauge(
		"strait_scheduler_chain_relay_oldest_due_seconds",
		metric.WithDescription("How long the oldest due chain has waited past its grace period"),
		metric.WithUnit("s"),
	)
	return chainRelayRuntimeMetrics{outcomes: outcomes, lag: lag, pending: pending, failed: failed, oldest: oldest}
}

func (m chainRelayRuntimeMetrics) record(ctx context.Context, stats store.RunChainStats) {
	m.pending.Record(ctx, int64(stats.Pending))
	m.failed.Record(ctx, int64(stats.Failed))
	m.oldest.Record(ctx, stats.OldestDue.Seconds())
}
