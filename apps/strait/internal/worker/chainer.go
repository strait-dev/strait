package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/sourcegraph/conc/panics"
	"github.com/sourcegraph/conc/pool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	chainPollInterval = 250 * time.Millisecond
	// chainTimeout bounds starting what a finished run chains to.
	chainTimeout     = 30 * time.Second
	chainWriteWait   = 10 * time.Second
	chainBatch       = 32
	chainConcurrency = 8
	// chainLease outlasts a batch whose every start takes chainTimeout. A claim
	// that outlives it starts nothing twice, because each start holds a key.
	chainLease = chainBatch / chainConcurrency * chainTimeout
	// The attempts span about an hour, well inside the life of a chain's key.
	chainMaxAttempts = 20
	chainRetryBase   = time.Second
	chainRetryMax    = 5 * time.Minute
)

const (
	chainStarted = "started"
	chainRefused = "refused"
	chainRetried = "retried"
	chainDropped = "dropped"
)

var (
	chainMeter = otel.Meter("strait/run_chains")
	// chainOutcomes counts the starts of chain targets and the chains that were
	// put back or given up.
	chainOutcomes, _ = chainMeter.Int64Counter("strait_run_chains_total",
		metric.WithDescription("Chain starts by outcome"), metric.WithUnit("1"))
	chainLag, _ = chainMeter.Float64Histogram("strait_run_chain_lag_seconds",
		metric.WithDescription("Time from the end of a run to the settling of its chain"), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.1, 0.25, 0.5, 1, 5, 30, 60, 300, 900, 3600))
)

func recordChainOutcome(ctx context.Context, outcome string) {
	chainOutcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// ChainQueue holds the chains that runs wrote when they ended.
type ChainQueue interface {
	ClaimRunChains(ctx context.Context, system store.SystemScope, limit int, lease time.Duration) ([]store.RunChain, error)
	FinishRunChain(ctx context.Context, system store.SystemScope, chain store.RunChain) error
	RetryRunChain(ctx context.Context, system store.SystemScope, chain store.RunChain, backoff time.Duration, cause string) error
}

// ChainRunStore reads a finished run and the job it ran.
type ChainRunStore interface {
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetJobAtVersion(ctx context.Context, jobID string, version int) (*domain.Job, error)
}

var (
	_ ChainQueue    = (*store.Queries)(nil)
	_ ChainRunStore = (*store.Queries)(nil)
)

// Chainer starts what finished runs chain to. A run writes its chain in the
// statement that ends it, whatever ended it, so a chain survives the process
// that ended the run.
type Chainer struct {
	queue   ChainQueue
	runs    ChainRunStore
	trigger *OnCompleteTrigger
	logger  *slog.Logger
	scope   store.SystemScope
}

// NewChainer returns a Chainer that starts targets through trigger.
func NewChainer(queue ChainQueue, runs ChainRunStore, trigger *OnCompleteTrigger, logger *slog.Logger) *Chainer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Chainer{queue: queue, runs: runs, trigger: trigger, logger: logger, scope: store.NewSystemScope("run-chains")}
}

// Run drains due chains until ctx ends.
func (c *Chainer) Run(ctx context.Context) {
	ticker := time.NewTicker(chainPollInterval)
	defer ticker.Stop()
	for {
		// A full batch means more may be due.
		for ctx.Err() == nil {
			claimed, err := c.Drain(ctx)
			if err != nil && ctx.Err() == nil {
				c.logger.Warn("chain drain failed", "error", err)
			}
			if claimed < chainBatch {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Drain claims the chains that are due, starts what they owe and returns how
// many it claimed.
func (c *Chainer) Drain(ctx context.Context) (int, error) {
	chains, err := c.queue.ClaimRunChains(ctx, c.scope, chainBatch, chainLease)
	if err != nil {
		return 0, fmt.Errorf("drain chains: %w", err)
	}
	workers := pool.New().WithMaxGoroutines(chainConcurrency)
	for _, chain := range chains {
		workers.Go(func() {
			// A process that is draining leaves what it has not begun to the next claim.
			if ctx.Err() != nil {
				return
			}
			c.settle(context.WithoutCancel(ctx), chain)
		})
	}
	workers.Wait()
	return len(chains), nil
}

// settle starts what one claimed chain owes and then finishes the chain or puts
// it back.
func (c *Chainer) settle(ctx context.Context, chain store.RunChain) {
	ctx, span := otel.Tracer("strait").Start(ctx, "worker.Chain")
	defer span.End()

	var err error
	if chain.Attempts <= chainMaxAttempts {
		startCtx, cancel := context.WithTimeout(ctx, chainTimeout)
		defer cancel()
		var catcher panics.Catcher
		catcher.Try(func() { err = c.start(startCtx, chain.RunID) })
		if recovered := catcher.Recovered(); recovered != nil {
			err = recovered.AsError()
		}
	} else {
		err = errors.New("claimed more often than a chain is tried")
	}

	writeCtx, cancel := context.WithTimeout(ctx, chainWriteWait)
	defer cancel()
	if err != nil && chain.Attempts < chainMaxAttempts {
		backoff := chainBackoff(chain.Attempts)
		recordChainOutcome(ctx, chainRetried)
		c.logger.Warn("chain failed, trying again", "run_id", chain.RunID, "attempt", chain.Attempts,
			"backoff", backoff, "error", err)
		if err := c.queue.RetryRunChain(writeCtx, c.scope, chain, backoff, err.Error()); err != nil {
			c.logger.Warn("chain not put back, its lease will", "run_id", chain.RunID, "error", err)
		}
		return
	}
	if err != nil {
		recordChainOutcome(ctx, chainDropped)
		c.logger.Error("chain given up", "run_id", chain.RunID, "attempts", chain.Attempts, "error", err)
	}
	if !chain.Since.IsZero() {
		chainLag.Record(ctx, time.Since(chain.Since).Seconds())
	}
	if err := c.queue.FinishRunChain(writeCtx, c.scope, chain); err != nil {
		c.logger.Warn("chain not finished, it will be claimed again", "run_id", chain.RunID, "error", err)
	}
}

// start starts what the stored run chains to. A run or a job that is gone, and a
// run that has left its final state, owe nothing.
func (c *Chainer) start(ctx context.Context, runID string) error {
	run, err := c.runs.GetRun(ctx, runID)
	if errors.Is(err, store.ErrRunNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	if run == nil || (run.Status != domain.RunStateCompleted && !run.Status.IsFailure()) {
		return nil
	}
	job, err := c.runs.GetJob(ctx, run.JobID)
	if err == nil && job != nil && job.Version != run.JobVersion {
		job, err = c.runs.GetJobAtVersion(ctx, run.JobID, run.JobVersion)
	}
	if errors.Is(err, store.ErrJobNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	if run.Status == domain.RunStateCompleted {
		return c.trigger.MaybeTrigger(ctx, run, job, run.Result)
	}
	return c.trigger.MaybeTriggerOnFailure(ctx, run, job, run.Error)
}

// chainBackoff doubles from chainRetryBase with each attempt, up to chainRetryMax.
func chainBackoff(attempts int) time.Duration {
	backoff := chainRetryBase
	for range attempts - 1 {
		backoff = min(2*backoff, chainRetryMax)
	}
	return backoff
}
