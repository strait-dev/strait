package logdrain

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

// The worker's use of the cursor is modeled in specs/logdrain/LogDrain.tla.

const (
	// defaultBatchRuns and defaultBatchEvents bound one request. A run with more
	// events than that is sent whole, in a request of its own.
	defaultBatchRuns   = 100
	defaultBatchEvents = 1000
	// defaultConcurrency is how many drains one node sends for at once. At 1,000
	// runs a second across 100 drains, 10 left a run waiting a median 70 ms and a
	// p99 of 130 ms for a free slot; 25 brings them to 12 ms and 20 ms, and a
	// higher number gains nothing more. A slot holds a database connection only
	// for the claim, the read, and the outcome write, never during the send.
	defaultConcurrency = 25

	// leaseDuration outlasts a batch's read, send and outcome write.
	leaseDuration = 2 * time.Minute
	sendTimeout   = time.Minute
	storeTimeout  = 10 * time.Second
	// shutdownGrace is how long a send in flight may take once the worker stops.
	shutdownGrace = 10 * time.Second

	retryBase = time.Second
	retryCap  = 5 * time.Minute
	// failuresBeforeSplit is how often a batch the endpoint answers with a server
	// error is sent, about an hour of backoff, before it is split to find the run
	// behind the error.
	failuresBeforeSplit = 20
	// failuresToSplitAgain is how often the batch after a good half of a split is
	// sent before it is split too, since the run behind the error is still ahead.
	failuresToSplitAgain = 3

	// feedRetention bounds how far behind a working drain can fall and still catch up.
	feedRetention = domain.LogDrainRetention
	// stopAfter is how long a drain may fail before it is turned off.
	stopAfter     = domain.LogDrainStopAfter
	sweepInterval = time.Minute
	sweepLimit    = 10_000
)

var (
	drainScope   = store.NewSystemScope("log-drain")
	errLeaseLost = errors.New("log drain lease lost")
)

// DrainStore holds the feed of finished runs and one cursor per drain.
type DrainStore interface {
	ClaimLogDrains(ctx context.Context, system store.SystemScope, limit, batchRuns int, lease, retention time.Duration) ([]domain.LogDrainClaim, error)
	ListLogDrainBatch(ctx context.Context, system store.SystemScope, claim domain.LogDrainClaim, limit int) ([]domain.LogDrainEvent, error)
	PinLogDrainBatch(ctx context.Context, claim domain.LogDrainClaim, upTo int64) (bool, error)
	AdvanceLogDrain(ctx context.Context, claim domain.LogDrainClaim, upTo int64, failures int, answer domain.LogDrainAnswer) (bool, error)
	DeferLogDrain(ctx context.Context, claim domain.LogDrainClaim, retry domain.LogDrainRetry) (bool, error)
	// RecordLogDrainDead tells the project, in its audit record, that the drain
	// gave up on runs.
	RecordLogDrainDead(ctx context.Context, system store.SystemScope, claim domain.LogDrainClaim, dead domain.LogDrainDead) error
	// DropOverdueLogDrainRuns passes runs a working drain is too far behind to
	// send, and tells the project, in one transaction.
	DropOverdueLogDrainRuns(ctx context.Context, system store.SystemScope, claim domain.LogDrainClaim, retention time.Duration) (int64, bool, error)
	// StopLogDrain turns off a drain that kept failing, and tells the project, in
	// one transaction. It reports false when the claim lost its lease or the drain
	// is off already.
	StopLogDrain(ctx context.Context, system store.SystemScope, claim domain.LogDrainClaim, stop domain.LogDrainStop) (bool, error)
	SweepLogDrainFeed(ctx context.Context, system store.SystemScope, retention time.Duration, limit int) (domain.LogDrainSweep, error)
}

var _ DrainStore = (*store.Queries)(nil)

// Worker sends each drain the events of its project's finished runs, in the
// order the event relay fed them, at least once. Any number of nodes may run
// one: a drain is leased to one of them at a time.
type Worker struct {
	store    DrainStore
	service  *Service
	interval time.Duration

	concurrency int
	batchRuns   int
	batchEvents int
	grace       time.Duration

	wake     chan struct{}
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	eventsCounter metric.Int64Counter
	logger        *slog.Logger
	// reported holds the drains whose unknown level names were logged.
	reported sync.Map
}

// NewWorker returns a worker that looks for new runs when it is woken, as soon
// as a send of its own finishes, and every interval in case a wake is lost.
func NewWorker(drains DrainStore, service *Service, interval time.Duration) *Worker {
	return &Worker{
		store:       drains,
		service:     service,
		interval:    interval,
		concurrency: defaultConcurrency,
		batchRuns:   defaultBatchRuns,
		batchEvents: defaultBatchEvents,
		grace:       shutdownGrace,
		wake:        make(chan struct{}, 1),
		stop:        make(chan struct{}),
		done:        make(chan struct{}),
		logger:      slog.Default(),
	}
}

// WithEventsCounter attaches an OTel counter for tracking log drain event outcomes.
func (w *Worker) WithEventsCounter(c metric.Int64Counter) *Worker {
	w.eventsCounter = c
	return w
}

// Run sends until ctx ends or Stop is called, then waits for what is in flight.
func (w *Worker) Run(ctx context.Context) {
	defer close(w.done)
	slog.Info("log drain worker started", "interval", w.interval, "concurrency", w.concurrency)

	// A send in flight outlives ctx by the grace period.
	sendCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()
	sends := pool.New("log drain send", pool.Policy{Workers: max(w.concurrency, 1)})
	finished := make(chan struct{}, w.concurrency)
	inFlight := 0

	poll := time.NewTicker(w.interval)
	defer poll.Stop()
	sweep := time.NewTicker(sweepInterval)
	defer sweep.Stop()

	for running := true; running; {
		claims := w.claim(ctx, w.concurrency-inFlight)
		for i := range claims {
			claim := claims[i]
			inFlight++
			// The pool starts every claim it is given: the batch is leased by now. serve
			// handles the panic of a send, so there is no error to read.
			_ = sends.Go(context.WithoutCancel(ctx), func(context.Context) (tick.None, error) {
				defer func() { finished <- struct{}{} }()
				w.serve(sendCtx, claim)
				return tick.None{}, nil
			})
		}
		select {
		case <-ctx.Done():
			running = false
		case <-w.stop:
			running = false
		case <-finished:
			inFlight--
		case <-w.wake:
		case <-poll.C:
		case <-sweep.C:
			w.sweep(ctx)
		}
	}

	timer := time.AfterFunc(w.grace, abort)
	defer timer.Stop()
	// The grace period ends the sends, so this wait needs no end of its own.
	if err := sends.Shutdown(context.WithoutCancel(ctx)); err != nil {
		slog.Error("log drain worker: stop sends", "error", err)
	}
}

// Wake makes the worker look for new runs now. It never blocks.
func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Stop signals the worker to stop and waits for Run to return.
func (w *Worker) Stop() {
	w.stopOnce.Do(func() { close(w.stop) })
	<-w.done
}

func (w *Worker) claim(ctx context.Context, limit int) []domain.LogDrainClaim {
	if w.store == nil || limit <= 0 || ctx.Err() != nil {
		return nil
	}
	claimCtx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	// An error can come with claims: one unreadable drain does not hold back the
	// others.
	claims, err := w.store.ClaimLogDrains(claimCtx, drainScope, limit, w.batchRuns, leaseDuration, feedRetention)
	if err != nil && ctx.Err() == nil {
		slog.Error("log drain worker: claim drains", "error", err)
	}
	return claims
}

// serve sends one claimed batch. A panic leaves the lease to expire, so the
// batch is sent again, and the other drains go on.
func (w *Worker) serve(ctx context.Context, claim domain.LogDrainClaim) {
	inFlight := drainMetrics().inFlight
	inFlight.Add(ctx, 1)
	defer inFlight.Add(context.WithoutCancel(ctx), -1)

	_, err := tick.Try(ctx, "log drain send", func(ctx context.Context) (tick.None, error) {
		w.deliver(ctx, claim)
		return tick.None{}, nil
	})
	if panicked, ok := errors.AsType[*tick.PanicError](err); ok {
		slog.Error("log drain worker: panic while sending",
			"drain_id", claim.Drain.ID, "project_id", claim.Drain.ProjectID,
			"error", panicked, "stack", string(panicked.Stack))
	}
}

// reportUnknownLevels logs, once per drain, the names in its filter that are not
// levels. The API refuses them now; a filter stored earlier may still hold one.
func (w *Worker) reportUnknownLevels(ctx context.Context, drain domain.LogDrain) {
	unknown := slices.DeleteFunc(slices.Clone(drain.LevelFilter), func(name string) bool {
		_, ok := domain.ParseLogLevel(name)
		return ok
	})
	if len(unknown) == 0 {
		return
	}
	if _, reported := w.reported.LoadOrStore(drain.ID, struct{}{}); reported {
		return
	}
	w.logger.WarnContext(ctx, "log drain worker: level_filter holds unknown names, which match only entries spelled the same",
		"drain_id", drain.ID, "project_id", drain.ProjectID, "unknown_levels", unknown)
}

// drainBatch is what one request carries.
type drainBatch struct {
	events []domain.LogDrainEvent
	// seqs are the feed rows the events came from, ascending.
	seqs []int64
	// upTo is where the cursor stands once the batch is done with.
	upTo int64
	// fedAt is when the oldest run of the batch was fed.
	fedAt time.Time
}

func (w *Worker) deliver(ctx context.Context, claim domain.LogDrainClaim) {
	ctx, span := otel.Tracer("strait").Start(ctx, "logdrain.Deliver")
	defer span.End()
	crashpoint.Hit(crashpoint.LogDrainAfterClaim)
	w.reportUnknownLevels(ctx, claim.Drain)
	if claim.Overdue {
		w.dropOverdue(ctx, claim)
		return
	}

	batch, err := w.read(ctx, claim)
	switch {
	case errors.Is(err, errLeaseLost):
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		slog.WarnContext(ctx, "log drain worker: lease lost before the send", "drain_id", claim.Drain.ID)
		return
	case err != nil:
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		slog.ErrorContext(ctx, "log drain worker: read batch", "drain_id", claim.Drain.ID, "project_id", claim.Drain.ProjectID, "error", err)
		failures := claim.Failures + 1
		w.postpone(ctx, claim, domain.LogDrainRetry{UpTo: claim.UpTo, Failures: failures, Delay: retryDelay(failures)})
		return
	case len(batch.events) == 0:
		w.advance(ctx, claim, batch.upTo, claim.Failures, domain.LogDrainAnswer{})
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	err = w.service.DrainBatch(sendCtx, &claim.Drain, batch.events)
	crashpoint.Hit(crashpoint.LogDrainAfterSend)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	w.settle(ctx, claim, batch, err)
}

// dropOverdue passes the runs of a working drain that are older than the feed keeps them.
func (w *Worker) dropOverdue(ctx context.Context, claim domain.LogDrainClaim) {
	dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	runs, held, err := w.store.DropOverdueLogDrainRuns(dropCtx, drainScope, claim, feedRetention)
	switch {
	case err != nil:
		slog.Error("log drain worker: drop overdue runs, trying again", "drain_id", claim.Drain.ID, "error", err)
		w.postpone(ctx, claim, domain.LogDrainRetry{UpTo: claim.UpTo, Failures: claim.Failures, Delay: retryDelay(claim.Failures + 1)})
	case !held:
		slog.Warn("log drain worker: lease lost before overdue runs were dropped", "drain_id", claim.Drain.ID)
	case runs > 0:
		drainMetrics().expired.Add(dropCtx, runs)
		slog.Error("log drain worker: drain is too far behind, runs dropped",
			"drain_id", claim.Drain.ID, "project_id", claim.Drain.ProjectID, "runs", runs, "retention", feedRetention)
	}
}

// stopDrain turns off a drain that has failed for stopAfter. It reports false when the drain goes on.
func (w *Worker) stopDrain(ctx context.Context, claim domain.LogDrainClaim, stop domain.LogDrainStop) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	stopped, err := w.store.StopLogDrain(ctx, drainScope, claim, stop)
	if err != nil {
		slog.Error("log drain worker: stop drain, trying again", "drain_id", claim.Drain.ID, "error", err)
	}
	if stopped {
		drainMetrics().stopped.Add(ctx, 1)
		slog.Error("log drain worker: drain turned off, it kept failing", "drain_id", claim.Drain.ID,
			"project_id", claim.Drain.ProjectID, "failing_for", claim.FailingFor, "last_error", stop.Error)
	}
	return stopped
}

// read loads the claimed batch. When its runs hold more events than a request
// may carry, the batch is ended earlier, and that end is stored before the send
// so that a repeat carries the same events.
//
//nolint:gocognit,nestif // the batch bound and the end stored for it are decided together
func (w *Worker) read(ctx context.Context, claim domain.LogDrainClaim) (drainBatch, error) {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()

	rows, err := w.store.ListLogDrainBatch(ctx, drainScope, claim, w.batchEvents+1)
	if err != nil {
		return drainBatch{}, fmt.Errorf("list batch: %w", err)
	}
	upTo := claim.UpTo
	if len(rows) > w.batchEvents {
		over := rows[w.batchEvents].Seq
		if fits := slices.IndexFunc(rows, func(row domain.LogDrainEvent) bool { return row.Seq == over }); fits > 0 {
			rows = rows[:fits]
			upTo = rows[fits-1].Seq
		} else {
			// One run alone is over the bound.
			upTo = over
			whole := claim
			whole.UpTo = over
			if rows, err = w.store.ListLogDrainBatch(ctx, drainScope, whole, math.MaxInt32); err != nil {
				return drainBatch{}, fmt.Errorf("list run: %w", err)
			}
		}
		if upTo < claim.UpTo {
			held, err := w.store.PinLogDrainBatch(ctx, claim, upTo)
			if err != nil {
				return drainBatch{}, fmt.Errorf("pin batch: %w", err)
			}
			if !held {
				return drainBatch{}, errLeaseLost
			}
		}
	}

	batch := drainBatch{upTo: upTo}
	if len(rows) == 0 {
		return batch, nil
	}
	batch.fedAt = rows[0].FedAt
	batch.seqs = lo.Uniq(lo.Map(rows, func(row domain.LogDrainEvent, _ int) int64 { return row.Seq }))
	// A run fed twice is sent once.
	batch.events = lo.UniqBy(rows, func(row domain.LogDrainEvent) string { return row.Event.ID })
	return batch, nil
}

// settle writes what the endpoint's answer means for the cursor.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one case per endpoint answer, each deciding the cursor
func (w *Worker) settle(ctx context.Context, claim domain.LogDrainClaim, batch drainBatch, sendErr error) {
	if sendErr == nil {
		w.count(ctx, "success", len(batch.events))
		drainMetrics().lag.Record(context.WithoutCancel(ctx), time.Since(batch.fedAt).Seconds())
		failures := 0
		if claim.Failures >= failuresBeforeSplit {
			failures = failuresBeforeSplit - failuresToSplitAgain
		}
		w.advance(ctx, claim, batch.upTo, failures, domain.LogDrainAnswer{Verdict: domain.LogDrainAccepted})
		return
	}
	if ctx.Err() != nil {
		// Cut off by shutdown: the endpoint gave no answer to hold against it.
		w.postpone(ctx, claim, domain.LogDrainRetry{UpTo: batch.upTo, Failures: claim.Failures})
		return
	}

	var statusErr *drainStatusError
	status := 0
	if errors.As(sendErr, &statusErr) {
		status = statusErr.statusCode
	}
	failures := claim.Failures + 1
	attrs := []any{
		"drain_id", claim.Drain.ID,
		"project_id", claim.Drain.ProjectID,
		"endpoint", redactedEndpoint(parseOrEmpty(claim.Drain.EndpointURL)),
		"status_code", status,
		"event_count", len(batch.events),
		"error", sendErr,
	}

	refusesContent := status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge ||
		status == http.StatusUnprocessableEntity
	permanent := statusErr != nil && statusErr.permanent()
	// A server error that outlasts the backoff may be one run's doing. Other
	// failures to reach the endpoint never are, so they are retried for as long
	// as the feed keeps the runs.
	stuck := status == http.StatusInternalServerError && failures >= failuresBeforeSplit

	// A refusal of the content is about the events. Any other answer, and none, is
	// about the endpoint, also when the batch is given up on.
	answer := domain.LogDrainAnswer{Verdict: domain.LogDrainFailed, Error: publicReason(sendErr)}
	if refusesContent {
		answer.Verdict = domain.LogDrainRefusedContent
	} else if claim.FailingFor >= stopAfter && w.stopDrain(ctx, claim, domain.LogDrainStop{
		UpTo: batch.upTo, Failures: failures, StatusCode: status, Error: answer.Error,
	}) {
		w.count(ctx, "error", len(batch.events))
		return
	}
	switch {
	case (refusesContent || stuck) && len(batch.seqs) > 1:
		retry := domain.LogDrainRetry{UpTo: batch.seqs[len(batch.seqs)/2-1], Failures: claim.Failures, Answer: answer}
		if stuck {
			retry.Failures, retry.Delay = failures, retryDelay(failures)
		}
		slog.Warn("log drain worker: splitting a batch the endpoint will not take", attrs...)
		drainMetrics().batches.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "split")))
		w.postpone(ctx, claim, retry)
	case permanent || stuck:
		// The endpoint refused the events in a way a repeat cannot fix, or kept
		// answering a lone run with a server error. The runs are given up on:
		// the project's audit record, the counters and this line say so, and the
		// cursor passes them only once the record is written.
		runIDs := lo.Uniq(lo.Map(batch.events, func(e domain.LogDrainEvent, _ int) string { return e.Event.RunID }))
		dead := domain.LogDrainDead{RunIDs: runIDs, Reason: domain.LogDrainDeadRefused, StatusCode: status, Events: len(batch.events)}
		if stuck {
			dead.Reason = domain.LogDrainDeadServerError
		}
		slog.Error("log drain worker: run marked dead, endpoint will not take the events",
			append(attrs, "run_id", runIDs[0], "run_count", len(runIDs), "reason", dead.Reason)...)
		if err := w.recordDead(ctx, claim, dead); err != nil {
			slog.Error("log drain worker: record runs given up on, trying again", "drain_id", claim.Drain.ID, "error", err)
			w.postpone(ctx, claim, domain.LogDrainRetry{UpTo: batch.upTo, Failures: failures, Delay: retryDelay(failures), Answer: answer})
			return
		}
		w.count(ctx, "dead", len(batch.events))
		drainMetrics().deadRuns.Add(context.WithoutCancel(ctx), int64(len(runIDs)),
			metric.WithAttributes(attribute.String("reason", dead.Reason)))
		w.advance(ctx, claim, batch.upTo, 0, answer)
	default:
		slog.Error("log drain worker: drain events", append(attrs, "attempt", failures)...)
		w.count(ctx, "error", len(batch.events))
		w.postpone(ctx, claim, domain.LogDrainRetry{UpTo: batch.upTo, Failures: failures, Delay: retryDelay(failures), Answer: answer})
	}
}

// recordDead writes the give-up to the project's audit record, even while the
// worker stops.
func (w *Worker) recordDead(ctx context.Context, claim domain.LogDrainClaim, dead domain.LogDrainDead) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	return w.store.RecordLogDrainDead(ctx, drainScope, claim, dead)
}

// retryDelay doubles from retryBase up to retryCap.
func retryDelay(failures int) time.Duration {
	delay := retryBase
	for range failures - 1 {
		if delay *= 2; delay >= retryCap {
			return retryCap
		}
	}
	return delay
}

func (w *Worker) count(ctx context.Context, status string, events int) {
	ctx = context.WithoutCancel(ctx)
	drainMetrics().batches.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", status)))
	if w.eventsCounter != nil {
		w.eventsCounter.Add(ctx, int64(events), metric.WithAttributes(attribute.String("status", status)))
	}
}

// advance and postpone write an outcome even while the worker stops. A write
// that fails leaves the lease to expire, and the batch is sent again.
func (w *Worker) advance(ctx context.Context, claim domain.LogDrainClaim, upTo int64, failures int, answer domain.LogDrainAnswer) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	held, err := w.store.AdvanceLogDrain(ctx, claim, upTo, failures, answer)
	reportOutcomeWrite(claim, held, err)
}

func (w *Worker) postpone(ctx context.Context, claim domain.LogDrainClaim, retry domain.LogDrainRetry) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	held, err := w.store.DeferLogDrain(ctx, claim, retry)
	reportOutcomeWrite(claim, held, err)
}

func reportOutcomeWrite(claim domain.LogDrainClaim, held bool, err error) {
	switch {
	case err != nil:
		slog.Error("log drain worker: write cursor", "drain_id", claim.Drain.ID, "error", err)
	case !held:
		slog.Warn("log drain worker: lease lost before the cursor was written", "drain_id", claim.Drain.ID)
	}
}

// sweep drops the feed rows no drain still needs.
func (w *Worker) sweep(ctx context.Context) {
	if w.store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	swept, err := w.store.SweepLogDrainFeed(ctx, drainScope, feedRetention, sweepLimit)
	if err != nil {
		slog.Error("log drain worker: sweep feed", "error", err)
		return
	}
	drainMetrics().behind.Record(ctx, swept.Behind)
	if swept.Expired > 0 {
		drainMetrics().expired.Add(ctx, swept.Expired)
		slog.Warn("log drain worker: drains that are off passed runs over the retention",
			"runs", swept.Expired, "retention", feedRetention)
	}
}
