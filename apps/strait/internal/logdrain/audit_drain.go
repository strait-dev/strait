package logdrain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/telemetry"
)

// siemBufferBatches is how many batches the event buffer holds at least.
const siemBufferBatches = 4

// Default batching and flushing tunables for the SIEM drain. These are used
// when the constructor receives zero values.
const (
	defaultSIEMBatchSize = 100
	// minSIEMBufferSize holds several passes of the event relay, each of which hands over as many
	// entries as it has events.
	minSIEMBufferSize = 4096

	// A full buffer holds the relay up for at most siemMaxWait at once, and for one part in
	// siemWaitShare of the time in all: the relay delivers for every other sink too, so an endpoint
	// slower than the entries come in loses some and costs the others little.
	siemMaxWait   = 2 * time.Second
	siemWaitShare = 10

	// Resilience tunables. Retries follow 100ms → 400ms → 1.6s with full
	// jitter, which is bounded above by roughly 2s + jitter, well under the
	// 30s HTTP client deadline. The breaker opens for 30s after 5 consecutive
	// failures; a single probe is allowed in half-open.
	siemMaxRetryAttempts         = 3
	siemBreakerFailureThreshold  = 5
	siemBreakerHalfOpenSuccesses = 1
)

const (
	defaultSIEMFlushInterval time.Duration = 10 * time.Second
	siemShutdownTimeout      time.Duration = 5 * time.Second
	// siemAbortGrace is how long Stop waits for the run loop to leave after it
	// cut the in-flight forward. The cut ends the HTTP request at once, so the
	// loop only has to move what is queued to the sub-DLQ.
	siemAbortGrace time.Duration = 500 * time.Millisecond
)

// Tunables exposed as vars (not consts) so tests can shrink timings.
var (
	siemRetryInitialBackoff = 100 * time.Millisecond
	siemRetryMaxBackoff     = 1600 * time.Millisecond
	siemRetryBackoffFactor  = 4.0
	siemBreakerOpenDuration = 30 * time.Second
	newAuditSIEMTransport   = httputil.NewExternalTransport
)

// errRequestConstruct wraps failures to build the outbound HTTP request
// (malformed URL, invalid method, etc.). These are deterministic and
// must not burn the retry budget or flip the circuit breaker: a second
// attempt will produce the same error.
var errRequestConstruct = errors.New("audit SIEM request construction failed")

// terminalStatusError wraps a 4xx HTTP response so retry policy and caller
// can distinguish "terminal reject" from "transient failure". 4xx responses
// are not retried; the batch is dropped to the SIEM sub-DLQ.
type terminalStatusError struct {
	status int
}

func (e *terminalStatusError) Error() string {
	return fmt.Sprintf("SIEM terminal status %d", e.status)
}

// retryableStatusError wraps a 5xx response. Retry policy treats it as
// retryable; caller records it as a 5xx exhaustion on final failure.
type retryableStatusError struct {
	status int
}

func (e *retryableStatusError) Error() string {
	return fmt.Sprintf("SIEM retryable status %d", e.status)
}

// AuditSIEMDrain forwards audit events to an external SIEM endpoint
// as NDJSON over HTTP POST. Each batch is sent with a Bearer token.
//
// When Start has been called, the drain maintains an internal buffered
// channel; Enqueue sends to it, waiting a bounded time while it is full, and the background goroutine
// flushes batches when either the batch size threshold is reached or
// the flush interval elapses.
type AuditSIEMDrain struct {
	endpoint          string
	endpointSanitized string
	authToken         string
	client            *http.Client
	logger            *slog.Logger
	batchSize         int
	flushInterval     time.Duration

	// Runtime state (populated by Start).
	ch chan domain.AuditEvent
	// loop holds the run goroutine, so Stop can wait for it with a limit.
	loop        *tick.Scope
	shutdownCh  chan struct{}
	startOnce   sync.Once
	stopOnce    sync.Once
	stopped     atomic.Bool
	droppedFull metric.Int64Counter

	// parentCtx is the context the run loop forwards under, a child of the one
	// handed to Start. flush calls derive their per-batch 30s deadline from it
	// so the cancel of loop, which Stop calls when its budget is spent, reaches
	// the in-flight HTTP request even mid-flush.
	parentCtx context.Context //nolint:containedctx // the run loop context, kept so Stop can cancel a flush in flight

	patience siemPatience

	// flushMu guards FlushNow against the run loop's flush so a final
	// synchronous flush never races with the goroutine reading from d.ch.
	flushMu sync.Mutex

	// Resilience and metrics.
	retryPolicy    guard.RetryPolicy
	breaker        *guard.Breaker
	breakerWasOpen atomic.Bool
	// breakerState reflects the current breaker state, as the breaker
	// reports each change. 0=closed, 1=half_open, 2=open.
	// Read by the BreakerState() observable gauge so operators can alert
	// on "stuck open" rather than "ever opened".
	breakerState   atomic.Int64
	forwardedCount metric.Int64Counter
	failedCount    metric.Int64Counter
	circuitOpenCnt metric.Int64Counter
	batchSizeHist  metric.Int64Histogram
	subDLQ         *failureRingBuffer
}

// Breaker state values returned by BreakerState. Constants are exported so
// gauge consumers and tests can compare without leaking the internal
// state enum of the breaker across packages.
const (
	BreakerStateClosed   int64 = 0
	BreakerStateHalfOpen int64 = 1
	BreakerStateOpen     int64 = 2
)

// failureRingBuffer is a bounded FIFO that retains the last N events that
// were dropped to the SIEM sub-DLQ (terminal 4xx or exhausted retries).
// It is the in-memory forensic trail for "events that never reached the
// SIEM" and is accessed by operators via DrainedFailures.
type failureRingBuffer struct {
	mu    sync.Mutex
	items []FailedForward
	cap   int
	next  int
	size  int
}

// FailedForward captures one event that could not be delivered to the SIEM.
type FailedForward struct {
	Event  domain.AuditEvent
	Reason string
	When   time.Time
}

func newFailureRingBuffer(capacity int) *failureRingBuffer {
	if capacity <= 0 {
		capacity = deadletter.SIEMFailureCapacity
	}
	return &failureRingBuffer{items: make([]FailedForward, capacity), cap: capacity}
}

func (r *failureRingBuffer) add(ev domain.AuditEvent, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items[r.next] = FailedForward{Event: ev, Reason: reason, When: time.Now()}
	r.next = (r.next + 1) % r.cap
	if r.size < r.cap {
		r.size++
	}
}

func (r *failureRingBuffer) snapshot() []FailedForward {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]FailedForward, r.size)
	start := (r.next - r.size + r.cap) % r.cap
	for i := range r.size {
		out[i] = r.items[(start+i)%r.cap]
	}
	return out
}

func (r *failureRingBuffer) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.size
}

// NewAuditSIEMDrain creates a new SIEM drain. Returns nil if endpoint is empty.
// batchSize and flushInterval fall back to defaults when non-positive.
func NewAuditSIEMDrain(endpoint, authToken string, batchSize int, flushInterval time.Duration) *AuditSIEMDrain {
	if endpoint == "" {
		return nil
	}
	if batchSize <= 0 {
		batchSize = defaultSIEMBatchSize
	}
	if flushInterval <= 0 {
		flushInterval = defaultSIEMFlushInterval
	}
	d := &AuditSIEMDrain{
		endpoint:          endpoint,
		endpointSanitized: sanitizeSIEMEndpoint(endpoint),
		authToken:         authToken,
		client: &http.Client{
			Timeout:   30 * time.Second,
			Transport: newAuditSIEMTransport(httputil.Strict()),
			// SIEM endpoint URL is validated, but a redirect target is not.
			// Refuse redirects to prevent SSRF pivots from a compromised
			// or misconfigured SIEM receiver.
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		logger:        slog.Default(),
		batchSize:     batchSize,
		flushInterval: flushInterval,
		subDLQ:        newFailureRingBuffer(deadletter.SIEMFailureCapacity),
	}
	d.retryPolicy = guard.RetryPolicy{
		Attempts: siemMaxRetryAttempts,
		Backoff:  tick.Backoff{Min: time.Millisecond}, // required, but siemRetryDelay gives every wait
		Delay:    func(attempt int, _ error) time.Duration { return siemRetryDelay(attempt) },
		RetryIf:  siemFailed,
	}
	d.breaker = guard.NewBreaker(guard.BreakerPolicy{
		Failures:  siemBreakerFailureThreshold,
		Cooldown:  siemBreakerOpenDuration,
		Successes: siemBreakerHalfOpenSuccesses,
		OnChange:  func(_, to guard.BreakerState) { d.breakerChanged(to) },
	})
	return d
}

// siemRetryDelay is the wait after attempt calls: 100ms, 400ms and so on up to the maximum, with a
// full jitter around it, so between nothing and twice as long.
func siemRetryDelay(attempt int) time.Duration {
	base := min(float64(siemRetryInitialBackoff)*math.Pow(siemRetryBackoffFactor, float64(attempt-1)), float64(siemRetryMaxBackoff))
	return max(time.Duration(base*2*rand.Float64()), 1) //nolint:gosec // jitter, not a secret
}

// siemFailed reports whether err is a transient failure of the SIEM: a network error or a 5xx. Only
// such an error is worth a retry. After a 4xx the SIEM is healthy and the payload was rejected, a request
// that cannot be built fails again in the same way, and the end of the caller's context is not a retry
// either (siemUnanswered says which of those ends count for the breaker).
func siemFailed(err error) bool {
	if _, ok := errors.AsType[*terminalStatusError](err); ok {
		return false
	}
	return err != nil && !errors.Is(err, errRequestConstruct) &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// siemUnanswered reports whether err counts against the breaker: a failure worth a retry, or a
// deadline. A SIEM that hangs until the deadline is down for the drain, so it counts, but its batch
// is not sent again: the deadline has passed for the retries too. A cancel still says nothing about
// the SIEM.
func siemUnanswered(err error) bool {
	return siemFailed(err) || errors.Is(err, context.DeadlineExceeded)
}

// BreakerState returns the current circuit-breaker state as one of
// BreakerStateClosed (0), BreakerStateHalfOpen (1), or BreakerStateOpen (2).
// Safe to call before Start; returns BreakerStateClosed for nil receivers
// or pre-Start drains. Designed for the strait_audit_siem_breaker_state
// observable gauge so operators can alert on a stuck-open breaker.
func (d *AuditSIEMDrain) BreakerState() int64 {
	if d == nil {
		return BreakerStateClosed
	}
	return d.breakerState.Load()
}

// SetDroppedCounter wires an optional Prometheus/OTel counter that is
// incremented every time Enqueue drops an event because the internal buffer
// is full. Safe to call before or after Start.
func (d *AuditSIEMDrain) SetDroppedCounter(c metric.Int64Counter) {
	if d == nil {
		return
	}
	d.droppedFull = c
}

// SetMetrics wires optional Prometheus/OTel instruments for forward outcomes.
// Any argument may be nil. Safe to call before or after Start.
func (d *AuditSIEMDrain) SetMetrics(forwarded, failed, circuitOpen metric.Int64Counter, batchSize metric.Int64Histogram) {
	if d == nil {
		return
	}
	d.forwardedCount = forwarded
	d.failedCount = failed
	d.circuitOpenCnt = circuitOpen
	d.batchSizeHist = batchSize
}

// SetHTTPClientForTest replaces the drain HTTP client for tests that use
// httptest loopback endpoints. Production callers should use the constructor,
// which installs the SSRF-safe external transport.
func (d *AuditSIEMDrain) SetHTTPClientForTest(client *http.Client) {
	if d == nil || client == nil {
		return
	}
	d.client = client
}

// DrainedFailures returns a snapshot of the in-memory SIEM sub-DLQ. Each
// entry is an audit event that could not be delivered to the SIEM endpoint
// (either a terminal 4xx or exhausted retries/circuit-open). The buffer is
// bounded; oldest entries are overwritten once the capacity is reached.
func (d *AuditSIEMDrain) DrainedFailures() []FailedForward {
	if d == nil || d.subDLQ == nil {
		return nil
	}
	return d.subDLQ.snapshot()
}

// DrainedFailureCount returns the number of entries currently retained in
// the SIEM sub-DLQ ring buffer.
func (d *AuditSIEMDrain) DrainedFailureCount() int {
	if d == nil || d.subDLQ == nil {
		return 0
	}
	return d.subDLQ.len()
}

// Start launches the background forwarder goroutine. Safe to call multiple
// times: only the first call takes effect. The goroutine runs until Stop
// signals shutdown via shutdownCh and the queued backlog is drained.
//
// The parent context is retained on the struct so per-batch flush calls can
// derive their 30s deadline from a context that Stop's cancellation reaches.
func (d *AuditSIEMDrain) Start(ctx context.Context) {
	if d == nil {
		return
	}
	d.startOnce.Do(func() {
		bufSize := max(d.batchSize*siemBufferBatches, minSIEMBufferSize)
		d.ch = make(chan domain.AuditEvent, bufSize)
		d.shutdownCh = make(chan struct{})
		d.openLoop(ctx, d.run)
	})
}

// Enqueue hands entries to the forwarder, in order. While the buffer is full it waits for room, as
// long as the patience of the drain lasts, and then drops what does not fit and counts it. It does not
// wait once ctx or the drain has ended. Uses a shutdown-signalling channel rather than closing d.ch
// directly, so a concurrent Stop cannot panic this send.
func (d *AuditSIEMDrain) Enqueue(ctx context.Context, entries ...domain.AuditEvent) {
	if d == nil || d.ch == nil || d.stopped.Load() {
		return
	}
	wait := roomWait{drain: d}
	defer wait.end()
	dropped := 0
	for i := range entries {
		select {
		case d.ch <- entries[i]:
			continue
		default:
		}
		if wait.put(ctx, entries[i]) {
			continue
		}
		if d.stopped.Load() {
			// Stop won the race, so drop silently: the post-Stop FlushNow call
			// is the authoritative flush path and the goroutine is exiting.
			return
		}
		dropped++
	}
	if dropped == 0 {
		return
	}
	if d.droppedFull != nil {
		d.droppedFull.Add(context.WithoutCancel(ctx), int64(dropped),
			metric.WithAttributes(attribute.String("reason", "buffer_full")))
	}
	d.logger.Warn("audit SIEM drain buffer full, dropping events", "count", dropped, "of", len(entries))
}

// roomWait is what one Enqueue waits for room in all.
type roomWait struct {
	drain *AuditSIEMDrain
	timer *time.Timer // set by the first wait
	over  bool
	spent time.Duration
}

// put gives entry to the full buffer once there is room, and reports false when none came in time.
func (w *roomWait) put(ctx context.Context, entry domain.AuditEvent) bool {
	if w.over {
		return false
	}
	started := time.Now()
	if w.timer == nil {
		w.timer = time.NewTimer(max(w.drain.patience.left(started), 0))
	}
	defer func() { w.spent += time.Since(started) }()
	select {
	case w.drain.ch <- entry:
		return true
	case <-w.timer.C:
	case <-ctx.Done():
	case <-w.drain.shutdownCh:
	}
	w.over = true
	return false
}

func (w *roomWait) end() {
	if w.timer != nil {
		w.timer.Stop()
		w.drain.patience.spend(w.spent)
	}
}

// siemPatience is how long callers may still wait for room: siemMaxWait at first, and it comes back
// at one part in siemWaitShare of the time that passes. The zero value is full.
type siemPatience struct {
	mu    sync.Mutex
	spent time.Duration
	at    time.Time // when spent was last brought up to date
}

func (p *siemPatience) left(now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.at.IsZero() {
		p.spent = max(p.spent-now.Sub(p.at)/siemWaitShare, 0)
	}
	p.at = now
	return siemMaxWait - p.spent
}

func (p *siemPatience) spend(waited time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.spent += waited
}

// Stop signals shutdown to the run goroutine and waits for it to drain any
// queued events. It waits at most the shorter of ctx and siemShutdownTimeout,
// so a misbehaving SIEM endpoint cannot hold shutdown. When that time is
// spent, Stop cuts the in-flight forward, gives the loop a moment to leave,
// and moves what is still queued to the sub-DLQ: the loop never outlives Stop
// by a 30s HTTP deadline. Stop never closes d.ch directly: closing shutdownCh
// is sufficient and avoids a send-to-closed race with a concurrent Enqueue.
func (d *AuditSIEMDrain) Stop(ctx context.Context) {
	if d == nil {
		return
	}
	d.stopOnce.Do(func() {
		d.stopped.Store(true)
		if d.shutdownCh != nil {
			close(d.shutdownCh)
		}
	})
	if d.loop == nil {
		return
	}
	budget, cancel := context.WithTimeout(ctx, siemShutdownTimeout)
	defer cancel()
	err := d.loop.Drain(budget)
	if err == nil {
		return
	}
	switch {
	case ctx.Err() != nil:
		d.logger.Warn("audit SIEM drain stop budget ended before the drain finished", "error", ctx.Err())
	case budget.Err() != nil:
		d.logger.Warn("audit SIEM drain did not finish within shutdown timeout",
			"timeout", siemShutdownTimeout)
	default:
		d.logger.Error("audit SIEM drain loop failed", "error", err)
	}

	d.loop.Cancel()
	grace, cancelGrace := context.WithTimeout(context.WithoutCancel(ctx), siemAbortGrace)
	defer cancelGrace()
	if err := d.loop.Drain(grace); err != nil {
		d.logger.Warn("audit SIEM drain loop did not leave after its cut", "error", err)
	}
	d.drainRemainingToSubDLQ() //nolint:contextcheck // runs on shutdown, after ctx is cancelled
}

// FlushNow forwards every event currently buffered in the drain channel as
// a single batch using ForwardBatch. Intended to be called synchronously
// during shutdown after the upstream drainer has stopped feeding new events
// but BEFORE Stop, so any events that arrived after the periodic flush
// interval still reach the SIEM. Idempotent and safe to call when the run
// goroutine has already exited; in that case the channel drain is empty
// and the call is a no-op.
//
// Holds d.flushMu so a concurrent run-loop flush cannot dequeue events
// behind FlushNow's back. If ForwardBatch fails, the events are recorded
// in the in-memory sub-DLQ via recordFailure (already in ForwardBatch).
func (d *AuditSIEMDrain) FlushNow(ctx context.Context) error {
	if d == nil || d.ch == nil {
		return nil
	}
	d.flushMu.Lock()
	defer d.flushMu.Unlock()
	batch := make([]domain.AuditEvent, 0, d.batchSize)
	// Non-blocking drain of whatever is currently buffered.
	for {
		select {
		case ev, ok := <-d.ch:
			if !ok {
				goto flush
			}
			batch = append(batch, ev)
		default:
			goto flush
		}
	}
flush:
	if len(batch) == 0 {
		return nil
	}
	flushCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return d.ForwardBatch(flushCtx, batch)
}

// ForwardBatch sends a slice of audit events to the SIEM endpoint as NDJSON.
// The call is wrapped in a retry policy (3 attempts, exponential backoff with
// full jitter, 5xx/network only) and a circuit breaker (opens after 5
// consecutive failures for 30s, with a single half-open probe). Terminal 4xx
// responses are NOT retried and the batch is recorded in the SIEM sub-DLQ.
func (d *AuditSIEMDrain) ForwardBatch(ctx context.Context, events []domain.AuditEvent) error {
	if d == nil || len(events) == 0 {
		return nil
	}

	// Serialize the batch once; every retry resends the same bytes.
	payload, err := encodeNDJSONBatch(events)
	if err != nil {
		return err
	}

	// The breaker counts a batch once, however often it was tried, and only if the SIEM failed it or
	// did not answer by the deadline. last
	// has the error of the caller.
	var last error
	attempts := guard.Retry(d.retryPolicy, func(ctx context.Context) (tick.None, error) {
		last = d.post(ctx, payload)
		return tick.None{}, last
	})
	_, execErr := d.breaker.Wrap(func(ctx context.Context) (tick.None, error) {
		if _, err := attempts(ctx); err != nil && ctx.Err() != nil {
			last = ctx.Err() // the caller gave up, perhaps between two attempts
		}
		if siemUnanswered(last) {
			return tick.None{}, last
		}
		return tick.None{}, nil
	})(ctx)
	if execErr == nil {
		execErr = last
	}

	if execErr != nil {
		d.recordFailure(ctx, events, execErr)
		return execErr
	}
	d.recordSuccess(ctx, len(events))
	d.logger.Info("audit events forwarded to SIEM",
		"count", len(events), "endpoint", d.endpointSanitized)
	return nil
}

// breakerChanged keeps the state for the gauge, and logs the change.
func (d *AuditSIEMDrain) breakerChanged(to guard.BreakerState) {
	switch to {
	case guard.BreakerOpen:
		d.breakerWasOpen.Store(true)
		d.breakerState.Store(BreakerStateOpen)
		if d.circuitOpenCnt != nil {
			d.circuitOpenCnt.Add(context.Background(), 1)
		}
		d.logger.Warn("audit SIEM circuit breaker opened",
			"endpoint", d.endpointSanitized,
			"threshold", siemBreakerFailureThreshold,
			"open_duration", siemBreakerOpenDuration)
	case guard.BreakerTrial:
		d.breakerState.Store(BreakerStateHalfOpen)
		d.logger.Info("audit SIEM circuit breaker half-open; probing endpoint",
			"endpoint", d.endpointSanitized)
	case guard.BreakerClosed:
		d.breakerState.Store(BreakerStateClosed)
		d.breakerWasOpen.Store(false)
		d.logger.Info("audit SIEM circuit breaker closed; endpoint healthy",
			"endpoint", d.endpointSanitized)
	}
}

// openLoop starts run in its own scope, whose context the forwards of it live under.
func (d *AuditSIEMDrain) openLoop(ctx context.Context, run func(context.Context)) {
	d.loop = tick.Open(ctx, 1)
	d.parentCtx = d.loop.Context()
	d.loop.Go("audit SIEM drain", func(ctx context.Context) (tick.None, error) {
		run(ctx)
		return tick.None{}, nil
	})
}

// post sends payload once. It drains and closes the response, since only the status matters.
func (d *AuditSIEMDrain) post(ctx context.Context, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("%w: request construction failed for %s", errRequestConstruct, d.endpointSanitized)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("User-Agent", "Strait-Audit-SIEM/1.0")
	if d.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+d.authToken)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	switch {
	case resp.StatusCode >= http.StatusInternalServerError:
		return &retryableStatusError{status: resp.StatusCode}
	case resp.StatusCode >= http.StatusBadRequest:
		return &terminalStatusError{status: resp.StatusCode}
	}
	return nil
}

func (d *AuditSIEMDrain) drainRemainingToSubDLQ() {
	if d.ch == nil {
		return
	}
	var abandoned int
	for {
		select {
		case ev, ok := <-d.ch:
			if !ok {
				goto done
			}
			d.subDLQ.add(ev, "shutdown_timeout")
			abandoned++
		default:
			goto done
		}
	}
done:
	if abandoned > 0 {
		d.logger.Warn("audit SIEM drain: events moved to sub-DLQ on shutdown timeout",
			"count", abandoned)
		if d.failedCount != nil {
			d.failedCount.Add(context.Background(), int64(abandoned),
				metric.WithAttributes(attribute.String("reason", "shutdown_timeout")))
		}
	}
}

// run reads from the channel and flushes whenever the batch is full or the
// ticker fires. Exits when shutdownCh is closed (post-drain) or the parent
// context is cancelled. Each flush call holds flushMu so a concurrent
// FlushNow cannot interleave with a periodic flush.
//
// Per-batch flush ctx is derived from d.parentCtx (the context passed to
// Start) so a Stop-driven cancellation reaches an in-flight HTTP request
// instead of running to its 30s deadline.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // the loop and its flush closures share the batch and its lock
func (d *AuditSIEMDrain) run(ctx context.Context) {
	ticker := time.NewTicker(d.flushInterval)
	defer ticker.Stop()

	batch := make([]domain.AuditEvent, 0, d.batchSize)

	// flushLocked forwards the current batch to the SIEM endpoint. Must be
	// called with d.flushMu already held. Resets batch to empty on return.
	flushLocked := func() { //nolint:contextcheck // the last flush must outlive a cancelled ctx
		if len(batch) == 0 {
			return
		}
		parent := d.parentCtx
		if parent == nil {
			parent = context.Background()
		}
		flushCtx, cancel := context.WithTimeout(parent, 30*time.Second)
		d.forwardRecovered(flushCtx, batch)
		cancel()
		batch = batch[:0]
	}

	// flush acquires flushMu then delegates to flushLocked. Used on the
	// normal ticker/batch-full paths where FlushNow may be concurrent.
	flush := func() {
		if len(batch) == 0 {
			return
		}
		d.flushMu.Lock()
		defer d.flushMu.Unlock()
		flushLocked()
	}

	for {
		select {
		case ev := <-d.ch:
			batch = append(batch, ev)
			if len(batch) >= d.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-d.shutdownCh:
			// Drain any remaining queued events under a single lock
			// acquisition so FlushNow cannot interleave with us while we
			// dequeue from d.ch. Holding the lock for the full drain is safe
			// here because shutdownCh is only closed once (by Stop) and the
			// caller blocks waiting for the loop: no new events are enqueued.
			d.flushMu.Lock()
			for {
				select {
				case ev := <-d.ch:
					batch = append(batch, ev)
					if len(batch) >= d.batchSize {
						flushLocked()
					}
				default:
					flushLocked()
					d.flushMu.Unlock()
					return
				}
			}
		case <-ctx.Done():
			// Best-effort drain under a single lock acquisition, same
			// rationale as the shutdownCh path above.
			d.flushMu.Lock()
			for {
				select {
				case ev := <-d.ch:
					batch = append(batch, ev)
					if len(batch) >= d.batchSize {
						flushLocked()
					}
				default:
					flushLocked()
					d.flushMu.Unlock()
					return
				}
			}
		}
	}
}

// forwardRecovered forwards one batch of the run loop. A panic ends that batch
// and not the loop: its events go to the sub-DLQ, as those of any other batch
// the endpoint did not take.
func (d *AuditSIEMDrain) forwardRecovered(ctx context.Context, batch []domain.AuditEvent) {
	panicked := telemetry.RunRecovered("audit SIEM drain", func() {
		if err := d.ForwardBatch(ctx, batch); err != nil {
			d.logger.Warn("audit SIEM batch forward failed",
				"count", len(batch), "error", err)
		}
	})
	if !panicked {
		return
	}
	for i := range batch {
		d.subDLQ.add(batch[i], forwardPanicReason)
	}
	if d.failedCount != nil {
		d.failedCount.Add(context.WithoutCancel(ctx), int64(len(batch)),
			metric.WithAttributes(attribute.String("reason", forwardPanicReason)))
	}
}

// sanitizeSIEMEndpoint returns a log-safe representation of the
// configured SIEM endpoint. Query strings can legitimately carry auth
// tokens (e.g. SIEM vendors that accept ?key=... for convenience) and
// the userinfo component (https://user:password@host/...) is explicit
// credentials. Both are stripped here so the drain's structured log
// lines and error traces never echo secrets back to stdout or Sentry.
// A malformed URL falls back to the scheme + host only.
func sanitizeSIEMEndpoint(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		// Unparseable: refuse to log the raw string because we cannot
		// reason about what is in it.
		return "[unparseable-endpoint]"
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

// ndjsonEncodeBufPool reuses bytes.Buffer instances across batch
// encodes. SIEM forward is a hot loop (one batch every few seconds
// under sustained load) and each batch previously allocated a fresh
// buffer plus a fresh json.Encoder. The pool keeps the Go heap quiet on
// steady-state traffic and lets the GC collect a small fixed set of
// buffers across the whole drain instead of one per batch.
//
//nolint:gochecknoglobals // pool must be shared across batch encodes
var ndjsonEncodeBufPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

// encodeNDJSONBatch serializes events as newline-delimited JSON. Exposed at
// package scope so the schema contract test can reuse the exact wire form.
// Allocates its output slice fresh because ForwardBatch reads from it across
// retries; the internal scratch buffer comes from ndjsonEncodeBufPool.
func encodeNDJSONBatch(events []domain.AuditEvent) ([]byte, error) {
	buf, ok := ndjsonEncodeBufPool.Get().(*bytes.Buffer)
	if !ok || buf == nil {
		buf = new(bytes.Buffer)
	}
	buf.Reset()
	defer func() {
		// Drop buffers that grew unreasonably large so one pathological
		// batch does not permanently bloat the pool's memory footprint.
		const maxPooledCap = 1 << 20 // 1 MiB
		if buf.Cap() <= maxPooledCap {
			ndjsonEncodeBufPool.Put(buf)
		}
	}()
	enc := json.NewEncoder(buf)
	for i := range events {
		if err := enc.Encode(&events[i]); err != nil {
			return nil, fmt.Errorf("encode audit event %d: %w", i, err)
		}
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out, nil
}

// recordSuccess updates success metrics for a forwarded batch.
func (d *AuditSIEMDrain) recordSuccess(ctx context.Context, n int) {
	if d.forwardedCount != nil {
		d.forwardedCount.Add(ctx, int64(n))
	}
	if d.batchSizeHist != nil {
		d.batchSizeHist.Record(ctx, int64(n))
	}
}

// recordFailure classifies a forward failure, increments the correct
// failed-total reason, and (for terminal or permanently-lost batches) spills
// the events into the in-memory SIEM sub-DLQ.
func (d *AuditSIEMDrain) recordFailure(ctx context.Context, events []domain.AuditEvent, err error) {
	reason := classifyForwardError(err)
	if d.failedCount != nil {
		d.failedCount.Add(ctx, int64(len(events)),
			metric.WithAttributes(attribute.String("reason", reason)))
	}
	for i := range events {
		d.subDLQ.add(events[i], reason)
	}
	d.logger.Warn("audit SIEM batch forward failed",
		"count", len(events),
		"endpoint", d.endpointSanitized,
		"reason", reason,
		"error", err)
}

// forwardPanicReason is the reason of events whose forward panicked.
const forwardPanicReason = "panic"

// classifyForwardError maps a ForwardBatch error into one of its four
// metrics reasons: network_error, siem_4xx, siem_5xx_exhausted, circuit_open.
func classifyForwardError(err error) string {
	if err == nil {
		return ""
	}
	if _, ok := errors.AsType[*terminalStatusError](err); ok {
		return "siem_4xx"
	}
	if _, ok := errors.AsType[*retryableStatusError](err); ok {
		return "siem_5xx_exhausted"
	}
	// The breaker refused the call.
	if errors.Is(err, guard.ErrBreakerOpen) {
		return "circuit_open"
	}
	return "network_error"
}
