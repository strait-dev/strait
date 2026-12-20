// Package webhook provides durable webhook delivery for event triggers.
//
// Deliveries are persisted to the webhook_deliveries table on creation,
// then processed by a background worker with exponential backoff. If all
// attempts are exhausted, the delivery moves to "dead" status (DLQ).
// This survives process restarts; no in-memory state is required.
package webhook

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/clickhouse"
	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	firstDeliveryTimeout     = 5 * time.Second
	retryDeliveryTimeout     = 15 * time.Second
	linearBackoffStepSeconds = 5
	// jitterShare caps jitter at one part in this many of the wait.
	jitterShare    = 5
	maxInt64Digits = 20
)

// DeliveryStore is the subset of store operations needed by the webhook worker.
type DeliveryStore interface {
	UpdateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	ClaimDueWebhookDeliveries(ctx context.Context, claim domain.WebhookClaim) ([]domain.WebhookDelivery, error)
	UpdateEventTriggerNotifyStatus(ctx context.Context, id string, notifyStatus string) error
	GetWebhookSubscriptionSending(ctx context.Context, subscriptionID string) (*store.WebhookSubscriptionSending, error)
}

// SecretDecryptor decrypts webhook signing secrets that were stored encrypted
// at rest. When STRAIT_ENCRYPTION_KEY is set, the API persists secrets as
// AES-GCM ciphertext; the delivery worker must decrypt before computing the
// outbound HMAC signature, otherwise subscribers cannot verify signatures.
type SecretDecryptor interface {
	Decrypt(ciphertext []byte) ([]byte, error)
}

const (
	defaultDeliveryConcurrency    = 50
	defaultWebhookMaxPayloadBytes = 1 << 20 // 1 MB
	defaultMaxBatchSize           = 50
	maxResponseBodyDrainBytes     = 1 << 20 // 1 MB: cap response body drain to prevent memory exhaustion
)

// webhookRand is a process-local PRNG used only for retry-backoff jitter.
// It's seeded from crypto/rand to avoid the deterministic default seed in
// math/rand/v2's NewPCG, which would make jitter predictable across pods.
// We don't need cryptographic randomness here, just enough to break up
// synchronized retry storms, so a non-blocking PCG is appropriate.
//
// math/rand/v2's *rand.Rand over PCG is not safe for concurrent use, so the
// delivery worker dispatches retries from many goroutines in parallel; guard
// access with webhookRandMu.
var webhookRand = func() *rand.Rand {
	var seed [16]byte
	_, _ = cryptorand.Read(seed[:])
	s1 := binary.LittleEndian.Uint64(seed[0:8])
	s2 := binary.LittleEndian.Uint64(seed[8:16])
	return rand.New(rand.NewPCG(s1, s2)) //nolint:gosec // jitter only; seeded from crypto/rand
}()

var (
	webhookRandMu               sync.Mutex
	newDefaultDeliveryTransport = httputil.NewExternalTransport
)

type DeliveryWorker struct {
	client *http.Client
	store  DeliveryStore
	logger *slog.Logger

	concurrency           int
	circuitBreaker        WebhookCircuitBreaker
	metrics               *telemetry.Metrics
	chExporter            *clickhouse.Exporter
	secretDecryptor       SecretDecryptor
	projectSecrets        ProjectWebhookSecrets
	maxPayloadBytes       int64
	batchByURL            bool
	maxBatchSize          int
	allowPrivateEndpoints bool
	requireTLS            bool
	httpTimeout           time.Duration
	httpIdleConnTimeout   time.Duration
	httpMaxIdleConns      int
	httpMaxIdleConnsHost  int
	httpTransportTuned    bool
	hostConcurrency       int
	outcomes              outcomeWriter
	wake                  chan struct{}
	stop                  chan struct{}
	abort                 chan struct{}
	done                  chan struct{}
	stopOnce              sync.Once
	abortOnce             sync.Once
	runStarted            atomic.Bool
}

// NewEventNotifier creates a new event notifier.
func NewEventNotifier(db DeliveryStore, logger *slog.Logger, opts ...DeliveryWorkerOption) *DeliveryWorker {
	return NewDeliveryWorker(db, logger, opts...)
}

type EventNotifier = DeliveryWorker

type DeliveryWorkerOption func(*DeliveryWorker)

func WithConcurrency(n int) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		if n > 0 {
			w.concurrency = n
		}
	}
}

// WithHostConcurrency bounds the requests this node keeps open to one endpoint
// host, so a slow host cannot take every slot. The transport keeps at least that
// many idle connections to a host, whatever limit it was configured with.
func WithHostConcurrency(n int) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		if n > 0 {
			w.hostConcurrency = n
			w.rebuildHTTPClient()
		}
	}
}

func WithCircuitBreaker(circuitBreaker WebhookCircuitBreaker) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.circuitBreaker = circuitBreaker
	}
}

func WithMetrics(metrics *telemetry.Metrics) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.metrics = metrics
	}
}

func WithChExporter(exporter *clickhouse.Exporter) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.chExporter = exporter
	}
}

func WithMaxPayloadBytes(maxPayloadBytes int64) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		if maxPayloadBytes > 0 {
			w.maxPayloadBytes = maxPayloadBytes
		}
	}
}

func WithHTTPTransport(timeout, idleConnTimeout time.Duration, maxIdleConns, maxIdleConnsPerHost int) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.httpTimeout = timeout
		w.httpIdleConnTimeout = idleConnTimeout
		w.httpMaxIdleConns = maxIdleConns
		w.httpMaxIdleConnsHost = maxIdleConnsPerHost
		w.httpTransportTuned = true
		w.rebuildHTTPClient()
	}
}

func WithAllowPrivateEndpoints(allow bool) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.allowPrivateEndpoints = allow
		w.rebuildHTTPClient()
	}
}

// WithRequireTLS refuses stored http destinations at send time when the
// deployment requires https.
func WithRequireTLS(require bool) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.requireTLS = require
	}
}

// noFollowRedirects refuses to follow HTTP redirects on outbound webhook
// deliveries. Following 3xx without re-validating the destination IP would
// allow a public webhook target to bounce the request to internal addresses
// (cloud metadata, 10.x, 127.x) after the initial SSRF check has passed.
func noFollowRedirects(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

func WithBatchByURL(enabled bool) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.batchByURL = enabled
	}
}

func WithMaxBatchSize(n int) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		if n > 0 {
			w.maxBatchSize = n
		}
	}
}

// WithSecretDecryptor wires a decryptor for webhook signing secrets stored
// encrypted at rest. Required when the API server is configured with a
// STRAIT_ENCRYPTION_KEY so that the outbound HMAC is computed over the
// plaintext secret subscribers know about, not the AES-GCM ciphertext.
func WithSecretDecryptor(dec SecretDecryptor) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.secretDecryptor = dec
	}
}

func NewDeliveryWorker(db DeliveryStore, logger *slog.Logger, opts ...DeliveryWorkerOption) *DeliveryWorker {
	if logger == nil {
		logger = slog.Default()
	}
	w := &DeliveryWorker{
		store:           db,
		logger:          logger,
		concurrency:     defaultDeliveryConcurrency,
		maxPayloadBytes: defaultWebhookMaxPayloadBytes,
		maxBatchSize:    defaultMaxBatchSize,
		hostConcurrency: defaultHostConcurrency,
		wake:            make(chan struct{}, 1),
		abort:           make(chan struct{}),
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
	}
	w.rebuildHTTPClient()
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// Wake asks the worker to claim now, for a caller that has just committed a
// delivery. It never blocks, and calls made while the worker is busy fold into
// one claim.
func (n *DeliveryWorker) Wake() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// RunWorker claims due deliveries and sends them until ctx is canceled or
// Shutdown is called, then waits for the requests still open. It claims when
// woken, when a slot frees up while deliveries may be waiting, and every
// pollInterval.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // the poll, wake and coalesced refill arms stay in one select
func (n *DeliveryWorker) RunWorker(ctx context.Context, pollInterval time.Duration) error {
	n.runStarted.Store(true)
	defer close(n.done)

	n.logger.Info("webhook delivery worker started",
		"poll_interval", pollInterval, "concurrency", n.concurrency, "host_concurrency", n.hostConcurrency)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	d := newDispatcher(n)
	// After abortSends, also when release raises a panic: no request outlives the worker.
	defer d.close(ctx)
	// Open requests outlive ctx so a shutdown lets them finish.
	sendCtx, abortSends := context.WithCancelCause(context.WithoutCancel(ctx))
	defer abortSends(nil)
	n.Wake()

	var refillTimer *time.Timer
	var refill <-chan time.Time
	stopRefill := func() {
		if refillTimer != nil && !refillTimer.Stop() {
			select {
			case <-refillTimer.C:
			default:
			}
		}
		refill = nil
	}
	defer func() {
		if refillTimer != nil {
			refillTimer.Stop()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			d.drain(sendCtx, abortSends)
			n.logger.Info("webhook delivery worker stopped")
			return nil
		case <-n.stop:
			d.drain(sendCtx, abortSends)
			n.logger.Info("webhook delivery worker stopped")
			return nil
		case unit := <-d.finished:
			d.release(sendCtx, unit)
			if d.more && refill == nil {
				if refillTimer == nil {
					refillTimer = time.NewTimer(dispatchCoalesce)
				} else {
					refillTimer.Reset(dispatchCoalesce)
				}
				refill = refillTimer.C
			}
			continue
		case <-ticker.C:
			stopRefill()
		case <-n.wake:
			stopRefill()
		case <-refill:
			refill = nil
		}

		if ctx.Err() == nil && !n.stopping() {
			d.fill(ctx, sendCtx)
		}
	}
}

func marshalDeliveryFallbackPayload(d *domain.WebhookDelivery) json.RawMessage {
	out, _ := json.Marshal(struct { //nolint:errchkjson // two strings always marshal
		TriggerID  string `json:"trigger_id"`
		DeliveryID string `json:"delivery_id"`
	}{TriggerID: publicid.Encode(domain.IDPrefixRunWait, d.EventTriggerID), DeliveryID: publicDeliveryID(d)})
	return out
}

// Shutdown stops claiming and waits for the open requests. When ctx ends first
// it cancels them; their claims expire and they are sent again.
func (n *DeliveryWorker) Shutdown(ctx context.Context) error {
	n.stopOnce.Do(func() {
		close(n.stop)
	})

	if !n.runStarted.Load() {
		return nil
	}

	select {
	case <-n.done:
		return nil
	case <-ctx.Done():
	}

	n.abortOnce.Do(func() { close(n.abort) })
	select {
	case <-n.done:
	case <-time.After(abortGrace):
	}
	return ctx.Err()
}

func (n *DeliveryWorker) rebuildHTTPClient() {
	// Per-request timeout via context; see attemptDelivery. Redirect following
	// is disabled to keep the SSRF guard intact on every hop.
	transport := newDefaultDeliveryTransport(httputil.AllowPrivate(n.allowPrivateEndpoints))
	if n.httpTransportTuned {
		transport = httputil.NewExternalTransport(httputil.AllowPrivate(n.allowPrivateEndpoints))
	}
	if n.httpIdleConnTimeout > 0 {
		transport.IdleConnTimeout = n.httpIdleConnTimeout
	}
	if n.httpMaxIdleConns > 0 {
		transport.MaxIdleConns = n.httpMaxIdleConns
	}
	if n.httpMaxIdleConnsHost > 0 {
		transport.MaxIdleConnsPerHost = n.httpMaxIdleConnsHost
	}
	// The node runs up to hostConcurrency requests at once against one endpoint.
	// A transport that keeps fewer idle connections to a host closes the rest when
	// a burst ends and dials them again for the next, paying a TCP and TLS
	// handshake on every call past the limit.
	if n.hostConcurrency > transport.MaxIdleConnsPerHost {
		transport.MaxIdleConnsPerHost = n.hostConcurrency
	}
	if transport.MaxIdleConns > 0 && transport.MaxIdleConns < transport.MaxIdleConnsPerHost {
		transport.MaxIdleConns = transport.MaxIdleConnsPerHost
	}
	n.client = &http.Client{
		Timeout:       n.httpTimeout,
		Transport:     transport,
		CheckRedirect: noFollowRedirects,
	}
}

// maybeDecryptSecret attempts to decrypt a webhook signing secret if a
// decryptor is wired. Returns the plaintext on success; returns the raw
// value with a warning log if decryption fails or no decryptor is set
// (the latter is the legitimate operating mode when STRAIT_ENCRYPTION_KEY
// is not configured).
func (n *DeliveryWorker) maybeDecryptSecret(deliveryID, kind, secret string) string {
	if secret == "" || n.secretDecryptor == nil {
		return secret
	}
	ciphertext, decodeErr := base64.StdEncoding.DecodeString(secret)
	if decodeErr != nil {
		ciphertext = []byte(secret)
	}
	plain, err := n.secretDecryptor.Decrypt(ciphertext)
	if err != nil {
		n.logger.Warn("failed to decrypt webhook signing secret; subscriber will not be able to verify signature",
			"delivery_id", deliveryID, "secret_kind", kind, "error", err)
		return secret
	}
	return string(plain)
}

func (n *DeliveryWorker) stopping() bool {
	select {
	case <-n.stop:
		return true
	default:
		return false
	}
}

func hasSignedDelivery(deliveries []domain.WebhookDelivery) bool {
	for i := range deliveries {
		if deliveries[i].SubscriptionID != "" || deliveries[i].WebhookSecret != "" {
			return true
		}
	}
	return false
}

// batchPayloadItem is a single entry in a batch webhook POST.
type batchPayloadItem struct {
	DeliveryID string          `json:"delivery_id"`
	DedupeKey  string          `json:"dedupe_key"`
	EventID    string          `json:"event_id,omitempty"`
	Payload    json.RawMessage `json:"payload"`
}

// recordAttempt counts one send of d, whose Attempts already includes it.
func (n *DeliveryWorker) recordAttempt(ctx context.Context, d *domain.WebhookDelivery, retryPolicy string) {
	if n.metrics == nil {
		return
	}
	n.metrics.WebhookDeliveryAttempts.Add(ctx, 1, metric.WithAttributes(attribute.String("retry_policy", retryPolicy)))
	if d.Attempts > 1 {
		n.metrics.WebhookRetryAttempts.Add(ctx, 1)
	}
}

// attemptBatchDelivery sends multiple deliveries to the same URL as a JSON array.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // send, fall back and settle of one batch, in order
func (n *DeliveryWorker) attemptBatchDelivery(ctx context.Context, webhookURL string, deliveries []domain.WebhookDelivery) {
	start := time.Now()
	now := time.Now()

	// One request for the events of many runs is in none of their traces: it links to each.
	ctx, span := otel.Tracer("strait").Start(ctx, "webhook.AttemptBatchDelivery", trace.WithAttributes(
		attribute.String("webhook.host", extractDomain(webhookURL)),
		attribute.Int("batch.size", len(deliveries)),
	), trace.WithLinks(deliveryLinks(deliveries)...)) //nolint:contextcheck // Each link is to the trace of a delivery.
	defer span.End()

	// Emit ClickHouse events for every delivery after the function returns,
	// regardless of success or failure (mirrors attemptDelivery's deferred emit).
	// Skipped on the payload-too-large fallback path because attemptDelivery
	// handles its own CH events there (avoids double-counting).
	var skipDeferredCHEvents bool
	defer func() { //nolint:contextcheck // the analytics record is kept even when ctx is cancelled
		if !skipDeferredCHEvents {
			n.enqueueBatchDeliveryEvents(deliveries, start)
		}
	}()

	if blocked := n.checkBatchCircuitBreaker(ctx, webhookURL, deliveries, now, span); blocked {
		return
	}
	if n.requireTLS && !httputil.URLIsHTTPS(webhookURL) {
		n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		errMsg := "webhook URL must use https"
		for i := range deliveries {
			n.recordFailure(ctx, &deliveries[i], now, false, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return
	}

	// Extract payloads first, preserving them so we can restore on fallback.
	extractedPayloads := make([]json.RawMessage, len(deliveries))
	items := make([]batchPayloadItem, len(deliveries))
	for i := range deliveries {
		deliveries[i].Attempts++
		extractedPayloads[i] = extractPayload(&deliveries[i])
		items[i] = batchPayloadItem{
			DeliveryID: publicDeliveryID(&deliveries[i]),
			DedupeKey:  dedupeKey(&deliveries[i]),
			EventID:    publicEventID(&deliveries[i]),
			Payload:    publicid.Object(extractedPayloads[i]),
		}
	}

	batchBody, err := json.Marshal(items)
	if err != nil {
		n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		for i := range deliveries {
			n.recordFailure(ctx, &deliveries[i], now, false, fmt.Sprintf("marshal batch: %v", err))
		}
		span.SetStatus(codes.Error, "marshal batch failed")
		return
	}

	// Check aggregate payload size; fall back to individual delivery if too large.
	if n.maxPayloadBytes > 0 && int64(len(batchBody)) > n.maxPayloadBytes {
		n.logger.Warn("batch payload too large, falling back to individual delivery",
			"url_host", extractDomain(webhookURL), "batch_size", len(deliveries), "payload_bytes", len(batchBody))
		// Reset attempts and restore payloads; attemptDelivery will re-increment
		// attempts and re-extract from LastError.
		for i := range deliveries {
			deliveries[i].Attempts--
			deliveries[i].LastError = string(extractedPayloads[i])
		}
		// Skip deferred CH events; each attemptDelivery emits its own.
		skipDeferredCHEvents = true
		// Each attemptDelivery asks the breaker again.
		n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		// Fan out concurrently, within the bound for one host.
		n.attemptEach(ctx, deliveries)
		return
	}

	if n.metrics != nil {
		n.metrics.WebhookPayloadBytes.Record(ctx, int64(len(batchBody)))
		for i := range deliveries {
			n.recordAttempt(ctx, &deliveries[i], retryPolicyForDelivery(&deliveries[i]))
		}
	}

	reqCtx, reqCancel := context.WithTimeout(ctx, 15*time.Second)
	defer reqCancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, webhookURL, bytes.NewReader(batchBody))
	if err != nil {
		n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		errMsg := "create request: invalid webhook URL"
		for i := range deliveries {
			n.recordFailure(ctx, &deliveries[i], now, false, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Strait-Batch", "true")
	req.Header.Set("X-Strait-Batch-Size", strconv.Itoa(len(deliveries)))
	store.SetTraceHeaders(ctx, req.Header)

	resp, err := n.client.Do(req)
	if err != nil {
		if aborted(ctx) {
			skipDeferredCHEvents = true
			n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
			span.SetStatus(codes.Error, errDeliveryAborted.Error())
			return
		}
		if n.circuitBreaker != nil {
			n.circuitBreaker.RecordFailure(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		}
		errMsg := "http request: " + sanitizeHTTPClientError(err)
		for i := range deliveries {
			n.recordFailure(ctx, &deliveries[i], now, true, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyDrainBytes))
		_ = resp.Body.Close()
	}()

	statusCode := resp.StatusCode
	span.SetAttributes(attribute.Int("status_code", statusCode))

	answer := storedResponseBody(resp.Body)
	for i := range deliveries {
		deliveries[i].LastResponseBody = &answer
	}

	if n.handleBatchResponseStatus(ctx, webhookURL, deliveries, now, statusCode, retryAfterDelay(resp.Header, now), span) {
		return
	}

	n.markBatchDelivered(ctx, webhookURL, deliveries, now, statusCode)
	n.logger.Info("webhook batch delivered", "url_host", extractDomain(webhookURL), "batch_size", len(deliveries))
}

// deliveryLinks links a span to the trace of each delivery that has one.
func deliveryLinks(deliveries []domain.WebhookDelivery) []trace.Link {
	links := make([]trace.Link, 0, len(deliveries))
	for i := range deliveries {
		link := trace.LinkFromContext(store.ContextWithTrace(context.Background(), deliveries[i].Traceparent, ""))
		if link.SpanContext.IsValid() {
			links = append(links, link)
		}
	}
	return links
}

// checkBatchCircuitBreaker checks the circuit breaker for webhookURL and records failures
// for all deliveries if the circuit is open. Returns true if the caller should return early.
func (n *DeliveryWorker) checkBatchCircuitBreaker(
	ctx context.Context,
	webhookURL string,
	deliveries []domain.WebhookDelivery,
	now time.Time,
	span trace.Span,
) bool {
	if n.circuitBreaker == nil {
		return false
	}
	cbKey := breakerKey(batchTenantScope(deliveries), webhookURL)
	canDeliver, err := n.circuitBreaker.CanDeliver(ctx, cbKey)
	if err != nil {
		n.logger.Warn("webhook circuit breaker check failed", "url_host", extractDomain(webhookURL), "error", err)
		return false
	}
	if !canDeliver {
		for i := range deliveries {
			n.deferCircuitBreakerRetry(ctx, &deliveries[i], now)
		}
		span.SetStatus(codes.Error, "circuit breaker is open")
		return true
	}
	return false
}

// handleBatchResponseStatus processes non-2xx HTTP responses for a batch delivery.
// Returns true if the caller should return early (error path).
//
//nolint:gocognit,maintidx // one branch per response status class
func (n *DeliveryWorker) handleBatchResponseStatus(
	ctx context.Context,
	webhookURL string,
	deliveries []domain.WebhookDelivery,
	now time.Time,
	statusCode int,
	retryAfter time.Duration,
	span trace.Span,
) bool {
	if statusCode < http.StatusOK {
		n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		errMsg := fmt.Sprintf("unexpected informational status %d", statusCode)
		for i := range deliveries {
			deliveries[i].LastStatusCode = &statusCode
			n.recordFailure(ctx, &deliveries[i], now, true, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return true
	}
	if statusCode == http.StatusTooManyRequests {
		n.releaseCircuit(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		errMsg := fmt.Sprintf("rate limited: status %d", statusCode)
		for i := range deliveries {
			deliveries[i].LastStatusCode = &statusCode
			n.recordFailureAfter(ctx, &deliveries[i], now, true, errMsg, retryAfter)
		}
		span.SetStatus(codes.Error, errMsg)
		return true
	}
	if statusCode >= http.StatusInternalServerError {
		if n.circuitBreaker != nil {
			n.circuitBreaker.RecordFailure(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		}
		errMsg := fmt.Sprintf("server error: status %d", statusCode)
		for i := range deliveries {
			deliveries[i].LastStatusCode = &statusCode
			n.recordFailure(ctx, &deliveries[i], now, true, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return true
	}
	if statusCode >= http.StatusBadRequest {
		n.circuitReachable(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		errMsg := fmt.Sprintf("client error: status %d", statusCode)
		for i := range deliveries {
			deliveries[i].LastStatusCode = &statusCode
			n.recordFailure(ctx, &deliveries[i], now, false, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return true
	}
	if statusCode >= http.StatusMultipleChoices {
		// 3xx: redirect. We deliberately do not follow redirects to defend
		// against SSRF-via-redirect, so a 3xx is a configuration error on
		// the receiver side and should not be treated as success.
		n.circuitReachable(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
		errMsg := fmt.Sprintf("redirect not followed: status %d", statusCode)
		for i := range deliveries {
			deliveries[i].LastStatusCode = &statusCode
			n.recordFailure(ctx, &deliveries[i], now, false, errMsg)
		}
		span.SetStatus(codes.Error, errMsg)
		return true
	}
	return false
}

// markBatchDelivered records a successful batch delivery for all deliveries.
func (n *DeliveryWorker) markBatchDelivered(ctx context.Context, webhookURL string, deliveries []domain.WebhookDelivery, now time.Time, statusCode int) {
	if n.circuitBreaker != nil {
		n.circuitBreaker.RecordSuccess(ctx, breakerKey(batchTenantScope(deliveries), webhookURL))
	}
	for i := range deliveries {
		n.markSingleDelivered(ctx, &deliveries[i], now, statusCode)
	}
}

// markSingleDelivered persists a delivered status for one webhook delivery.
func (n *DeliveryWorker) markSingleDelivered(ctx context.Context, d *domain.WebhookDelivery, now time.Time, statusCode int) {
	d.Status = domain.WebhookStatusDelivered
	d.DeliveredAt = &now
	d.LastError = ""
	d.LastStatusCode = &statusCode
	updated, err := n.updateWebhookDelivery(ctx, d)
	if err != nil {
		n.logger.Error("failed to mark webhook delivered", "delivery_id", d.ID, "error", err)
		return
	}
	if !updated {
		n.logger.Warn("skipped webhook delivered update after lost claim", "delivery_id", d.ID)
		return
	}
	if n.metrics != nil {
		n.metrics.WebhookDeliveriesTotal.Add(ctx, 1, metric.WithAttributes(
			attribute.String("status", "delivered"),
			attribute.String("retry_policy", retryPolicyForDelivery(d)),
		))
	}
	if d.EventTriggerID != "" {
		_ = n.store.UpdateEventTriggerNotifyStatus(ctx, d.EventTriggerID, "sent")
	}
}

// enqueueBatchDeliveryEvents emits a ClickHouse event for each delivery in a batch.
func (n *DeliveryWorker) enqueueBatchDeliveryEvents(deliveries []domain.WebhookDelivery, start time.Time) {
	durationMs := uint64(max(time.Since(start).Milliseconds(), 0))
	for i := range deliveries {
		eventType := "run_webhook"
		if deliveries[i].EventTriggerID != "" {
			eventType = "event_trigger_notify"
		}
		n.enqueueDeliveryEvent(&deliveries[i], durationMs, eventType)
	}
}

// extractPayload returns the JSON payload for a delivery. The canonical source
// is d.Payload (persisted on insert). Older rows that predate the payload
// column stash the payload inside d.LastError; in that case we lift it back
// out and clear LastError so a subsequent retry-error message cannot be
// mistaken for the payload. The minimal fallback exists for rows missing both.
func extractPayload(d *domain.WebhookDelivery) json.RawMessage {
	if len(d.Payload) > 0 {
		return d.Payload
	}
	if d.LastError != "" && json.Valid([]byte(d.LastError)) {
		payload := json.RawMessage(d.LastError)
		d.LastError = ""
		return payload
	}
	return marshalDeliveryFallbackPayload(d)
}

// groupByURL groups deliveries by (tenant scope, webhook_url). Including the
// tenant scope keeps cross-tenant deliveries to the same external URL out of the
// same batch and out of the same circuit-breaker bucket; otherwise one
// tenant's failing endpoint would silently trip the breaker for every other
// tenant pointing at the same host.
func groupByURL(deliveries []domain.WebhookDelivery) map[string][]domain.WebhookDelivery {
	groups := make(map[string][]domain.WebhookDelivery, len(deliveries))
	for i := range deliveries {
		key := breakerKey(deliveryTenantScope(deliveries[i]), deliveries[i].WebhookURL)
		groups[key] = append(groups[key], deliveries[i])
	}
	return groups
}

// breakerKey composes a tenant-scoped key for circuit-breaker / batching
// lookups. Callers that lack an org ID should pass a project-scoped fallback
// rather than collapsing unrelated tenants into one URL-only bucket.
func breakerKey(tenantScope, target string) string {
	if tenantScope == "" {
		return target
	}
	return tenantScope + "|" + target
}

func deliveryTenantScope(delivery domain.WebhookDelivery) string {
	if delivery.OrgID != "" {
		return "org:" + delivery.OrgID
	}
	if delivery.ProjectID != "" {
		return "project:" + delivery.ProjectID
	}
	return ""
}

// batchTenantScope returns the tenant scope (org, falling back to project)
// shared by every delivery in a batch. groupByURL groups by this same scope, so
// the first non-empty value represents the whole batch. Keying the circuit
// breaker on the tenant scope, rather than OrgID alone, prevents deliveries
// with an empty OrgID from collapsing unrelated tenants into one URL-only
// breaker bucket, where one tenant's failures could trip another's breaker.
func batchTenantScope(deliveries []domain.WebhookDelivery) string {
	for i := range deliveries {
		if scope := deliveryTenantScope(deliveries[i]); scope != "" {
			return scope
		}
	}
	return ""
}

// chunkDeliveries splits a slice into chunks of at most size elements.
func chunkDeliveries(deliveries []domain.WebhookDelivery, size int) [][]domain.WebhookDelivery {
	if len(deliveries) == 0 || size <= 0 {
		return nil
	}
	chunks := make([][]domain.WebhookDelivery, 0, (len(deliveries)+size-1)/size)
	for i := 0; i < len(deliveries); i += size {
		end := min(i+size, len(deliveries))
		chunks = append(chunks, deliveries[i:end])
	}
	return chunks
}

// enqueueDeliveryEvent sends a WebhookDeliveryEventRecord to the ClickHouse exporter.
func (n *DeliveryWorker) enqueueDeliveryEvent(d *domain.WebhookDelivery, durationMs uint64, eventType string) {
	if n.chExporter == nil {
		return
	}
	var statusCode uint16
	if d.LastStatusCode != nil && *d.LastStatusCode > 0 {
		statusCode = uint16(*d.LastStatusCode) //nolint:gosec // HTTP status codes fit in uint16
	}
	var deliveredAt *time.Time
	if d.DeliveredAt != nil {
		t := *d.DeliveredAt
		deliveredAt = &t
	}
	rec := clickhouse.WebhookDeliveryEventRecord{
		DeliveryID:     d.ID,
		RunID:          d.RunID,
		JobID:          d.JobID,
		ProjectID:      d.ProjectID,
		WebhookURL:     d.WebhookURL,
		Status:         d.Status,
		Attempts:       uint8(min(d.Attempts, math.MaxUint8)), //nolint:gosec // clamped to uint8 range
		LastStatusCode: statusCode,
		DurationMs:     durationMs,
		EventType:      eventType,
		CreatedAt:      d.CreatedAt,
		DeliveredAt:    deliveredAt,
	}
	n.chExporter.Enqueue(rec)
}

type deliverySigningSecrets struct {
	current              string
	previous             string
	previousGraceExpires *time.Time
}

func webhookDeliveryPayload(d *domain.WebhookDelivery) []byte {
	if len(d.Payload) > 0 {
		return d.Payload
	}
	if d.LastError != "" {
		var js json.RawMessage
		if json.Unmarshal([]byte(d.LastError), &js) == nil {
			payload := []byte(d.LastError)
			// Clear LastError after lifting the legacy-row payload out of it, so a
			// subsequent failed-attempt error message cannot be mistaken for the
			// payload on the next retry (matches extractPayload on the batch path).
			d.LastError = ""
			return payload
		}
	}
	return marshalDeliveryFallbackPayload(d)
}

func webhookDeliveryTimeout(attempts int) time.Duration {
	if attempts > 1 {
		return retryDeliveryTimeout
	}
	return firstDeliveryTimeout
}

var (
	headerContentTypeKey = http.CanonicalHeaderKey("Content-Type")
	headerTriggerIDKey   = http.CanonicalHeaderKey("X-Strait-Trigger-Id")
	headerRunIDKey       = http.CanonicalHeaderKey("X-Run-Id")
	headerJobIDKey       = http.CanonicalHeaderKey("X-Job-Id")
	headerDeliveryIDKey  = http.CanonicalHeaderKey("X-Strait-Delivery-Id")
	headerAttemptKey     = http.CanonicalHeaderKey("X-Strait-Attempt")
	headerDedupeKey      = http.CanonicalHeaderKey(dedupeKeyHeader)
	headerEventIDKey     = http.CanonicalHeaderKey(eventIDHeader)
	contentTypeJSONValue = []string{"application/json"}
)

func applyDeliveryMetadataHeaders(req *http.Request, d *domain.WebhookDelivery) {
	headers := req.Header
	if len(headers) == 0 {
		headers = make(http.Header, 8)
		req.Header = headers
	}
	// The header values share one array instead of allocating a slice per
	// header. Header.Set creates one slice for each value it stores.
	var values [7]string
	headers[headerContentTypeKey] = contentTypeJSONValue
	i := 0
	if d.EventTriggerID != "" {
		values[i] = publicid.Encode(domain.IDPrefixRunWait, d.EventTriggerID)
		headers[headerTriggerIDKey] = values[i : i+1 : i+1]
		i++
	}
	if d.RunID != "" {
		values[i] = publicid.Encode(domain.IDPrefixRun, d.RunID)
		headers[headerRunIDKey] = values[i : i+1 : i+1]
		i++
	}
	if d.JobID != "" {
		values[i] = publicid.Encode(domain.IDPrefixJob, d.JobID)
		headers[headerJobIDKey] = values[i : i+1 : i+1]
		i++
	}
	values[i] = publicDeliveryID(d)
	headers[headerDeliveryIDKey] = values[i : i+1 : i+1]
	i++
	values[i] = deliveryAttemptHeader(d.Attempts, d.MaxAttempts)
	headers[headerAttemptKey] = values[i : i+1 : i+1]
	i++
	values[i] = dedupeKey(d)
	headers[headerDedupeKey] = values[i : i+1 : i+1]
	i++
	if id := publicEventID(d); id != "" {
		values[i] = id
		headers[headerEventIDKey] = values[i : i+1 : i+1]
	}
}

func deliveryAttemptHeader(attempts, maxAttempts int) string {
	var buf [44]byte
	out := strconv.AppendInt(buf[:0], int64(attempts), 10)
	out = append(out, '/')
	out = strconv.AppendInt(out, int64(maxAttempts), 10)
	return string(out)
}

// deliverySigningSecrets are the secrets that sign d: those of its subscription, read for this send, or those of
// the project or the job for a delivery of no subscription.
func (n *DeliveryWorker) deliverySigningSecrets(
	ctx context.Context,
	d *domain.WebhookDelivery,
	sending subscriptionRead,
) (deliverySigningSecrets, error) {
	if d.SubscriptionID == "" {
		ofProject, err := n.projectSigningSecrets(ctx, d)
		if err != nil || ofProject.current != "" || d.WebhookSecret == "" {
			return ofProject, err
		}
		return deliverySigningSecrets{
			current: n.maybeDecryptSecret(d.ID, "job", d.WebhookSecret),
		}, nil
	}

	if sending.err != nil {
		return deliverySigningSecrets{}, sending.err
	}
	sub := sending.sub
	current := n.maybeDecryptSecret(d.ID, "current", sub.Secret)
	if current == "" {
		return deliverySigningSecrets{}, errors.New("webhook subscription signing secret unavailable")
	}
	return deliverySigningSecrets{
		current:              current,
		previous:             n.maybeDecryptSecret(d.ID, "previous", sub.PreviousSecret),
		previousGraceExpires: sub.PreviousExpiresAt,
	}, nil
}

func applyDeliverySignatureHeaders(
	req *http.Request,
	d *domain.WebhookDelivery,
	body []byte,
	signatureTimestamp string,
	secrets deliverySigningSecrets,
	now time.Time,
) {
	keyID := d.ID
	if secrets.current == "" {
		// Without a secret the two keys show the id instead of a hash of it.
		keyID = publicDeliveryID(d)
	}
	req.Header.Set("X-Strait-Idempotency-Key", computeIdempotencyKeyString(secrets.current, keyID, d.Attempts))
	req.Header.Set("X-Strait-Replay-Key", computeReplayKeyString(secrets.current, keyID))
	if secrets.current == "" {
		return
	}

	sig := "v1=" + ComputeTimestampedHMACSHA256(secrets.current, signatureTimestamp, body)
	req.Header.Set("X-Strait-Signature", sig)
	req.Header.Set("X-Webhook-Signature", sig)
	if secrets.previous != "" && secrets.previousGraceExpires != nil && now.Before(*secrets.previousGraceExpires) {
		oldSig := "v1=" + ComputeTimestampedHMACSHA256(secrets.previous, signatureTimestamp, body)
		req.Header.Set("X-Strait-Signature-Old", oldSig)
		req.Header.Set("X-Webhook-Signature-Old", oldSig)
	}
}

// enqueueAttemptEvent records an attempt of d that began at start for the delivery analytics.
func (n *DeliveryWorker) enqueueAttemptEvent(d *domain.WebhookDelivery, start time.Time) {
	durationMs := uint64(max(time.Since(start).Milliseconds(), 0))
	eventType := "run_webhook"
	if d.EventTriggerID != "" {
		eventType = "event_trigger_notify"
	}
	n.enqueueDeliveryEvent(d, durationMs, eventType)
}

// attemptDelivery makes one HTTP request for a delivery.
func (n *DeliveryWorker) attemptDelivery(ctx context.Context, d *domain.WebhookDelivery) {
	start := time.Now()
	now := time.Now()
	retryPolicy := retryPolicyForDelivery(d)

	// The attempt is in the trace of the event it announces, which is that of the run.
	ctx = store.ContextWithTrace(ctx, d.Traceparent, "")
	ctx, span := otel.Tracer("strait").Start(ctx, "webhook.AttemptDelivery", trace.WithAttributes(
		attribute.String("delivery.id", d.ID),
		attribute.String("webhook.host", extractDomain(d.WebhookURL)),
		attribute.Int("attempt", d.Attempts+1),
		attribute.Int("max_attempts", d.MaxAttempts),
		attribute.Int("status_code", 0),
	))
	defer span.End()

	// A delivery that follows its subscription without a request is no attempt: it is not timed and
	// not counted for the receiver.
	sending, settled := n.readSubscription(ctx, d, now)
	if settled {
		return
	}

	defer func() {
		if n.metrics != nil {
			n.metrics.WebhookDeliveryDuration.Record(ctx, time.Since(start).Seconds())
		}
	}()

	// Enqueue ClickHouse record after every delivery attempt (success or failure).
	defer n.enqueueAttemptEvent(d, start) //nolint:contextcheck // the analytics record is kept even when ctx is cancelled

	if !n.checkDeliveryCircuit(ctx, d, now, span) {
		return
	}

	d.Attempts++
	n.recordAttempt(ctx, d, retryPolicy)

	prepared, ok := n.prepareDeliveryRequest(ctx, d, sending, now, span)
	if !ok {
		return
	}
	defer prepared.cancel()

	resp, ok := n.executeDeliveryRequest(ctx, d, prepared.request, now, span)
	if !ok {
		return
	}
	defer closeDeliveryResponseBody(resp)

	answer := storedResponseBody(resp.Body)
	d.LastResponseBody = &answer
	n.handleDeliveryResponse(ctx, d, now, retryPolicy, resp.StatusCode, retryAfterDelay(resp.Header, now), span)
}

type preparedDeliveryRequest struct {
	request *http.Request
	cancel  context.CancelFunc
}

func (n *DeliveryWorker) prepareDeliveryRequest(
	ctx context.Context,
	d *domain.WebhookDelivery,
	sending subscriptionRead,
	now time.Time,
	span trace.Span,
) (preparedDeliveryRequest, bool) {
	if n.requireTLS && !httputil.URLIsHTTPS(d.WebhookURL) {
		n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		errMsg := "webhook URL must use https"
		n.recordFailure(ctx, d, now, false, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return preparedDeliveryRequest{}, false
	}
	body := publicid.Object(webhookDeliveryPayload(d))
	if !n.recordAndValidatePayloadSize(ctx, d, body, now, span) {
		return preparedDeliveryRequest{}, false
	}

	reqCtx, cancel := context.WithTimeout(ctx, webhookDeliveryTimeout(d.Attempts))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, d.WebhookURL, bytes.NewReader(body))
	if err != nil {
		cancel()
		n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		errMsg := "create request: invalid webhook URL"
		n.recordFailure(ctx, d, now, false, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return preparedDeliveryRequest{}, false
	}
	signatureTimestamp := strconv.FormatInt(now.UTC().Unix(), 10)
	req.Header.Set("X-Strait-Timestamp", signatureTimestamp)
	applyDeliveryMetadataHeaders(req, d)
	store.SetTraceHeaders(ctx, req.Header)

	secrets, err := n.deliverySigningSecrets(ctx, d, sending)
	if err != nil {
		cancel()
		n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		n.logger.Warn("failed to look up webhook signing secret", "delivery_id", d.ID, "subscription_id", d.SubscriptionID, "error", err)
		errMsg := "webhook subscription signing secret unavailable"
		if errors.Is(err, errProjectSecretUnavailable) {
			errMsg = errProjectSecretUnavailable.Error()
		}
		n.recordFailure(ctx, d, now, true, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return preparedDeliveryRequest{}, false
	}
	applyDeliverySignatureHeaders(req, d, body, signatureTimestamp, secrets, now)
	return preparedDeliveryRequest{request: req, cancel: cancel}, true
}

// subscriptionRead is the subscription of a delivery as the send read it, or the error of that read.
type subscriptionRead struct {
	sub *store.WebhookSubscriptionSending
	err error
}

// readSubscription reads the subscription of d once, at the send: where the delivery goes now, whether it may go,
// and the secrets that sign it. settled reports that followSubscription ended or put back the delivery without a
// request. A delivery of no subscription reads nothing.
func (n *DeliveryWorker) readSubscription(ctx context.Context, d *domain.WebhookDelivery, now time.Time) (subscriptionRead, bool) {
	if d.SubscriptionID == "" {
		return subscriptionRead{}, false
	}
	var read subscriptionRead
	read.sub, read.err = n.store.GetWebhookSubscriptionSending(ctx, d.SubscriptionID)
	return read, n.followSubscription(ctx, d, read, now)
}

// followSubscription settles a delivery that does not go out as it was claimed, and reports whether it did.
// A delivery of a deleted subscription, or of one that is off, is canceled with the reason as its error. One
// whose subscription has another address now is put back, due at once: its outcome takes the new address,
// which the review of URLs looks at. None of them sends a request or uses an attempt, so none counts against
// the receiver: not for the circuit breaker, the dead letters or the numbers of its health.
func (n *DeliveryWorker) followSubscription(ctx context.Context, d *domain.WebhookDelivery, read subscriptionRead, now time.Time) bool {
	switch sub := read.sub; {
	case errors.Is(read.err, store.ErrWebhookSubscriptionNotFound):
		// The delete cancels the deliveries it sees. This one was queued while the delete was under way.
		n.cancelDelivery(ctx, d, store.ErrWebhookDeliveryUnsubscribed)
	case read.err != nil:
		// The send reports the error as a failure to read the secret.
		return false
	case !sub.Active:
		n.cancelDelivery(ctx, d, store.ErrWebhookDeliverySubscriptionOff)
	case sub.WebhookURL != d.WebhookURL:
		n.moveToSubscription(ctx, d, now)
	default:
		return false
	}
	return true
}

// cancelDelivery ends a claimed delivery that is not sent, with reason as its error.
func (n *DeliveryWorker) cancelDelivery(ctx context.Context, d *domain.WebhookDelivery, reason error) {
	d.Status = domain.WebhookStatusCanceled
	d.NextRetryAt = nil
	d.LastError = reason.Error()
	updated, err := n.updateWebhookDelivery(ctx, d)
	if err != nil {
		// The claim runs out and the next one cancels it.
		n.logger.Error("failed to cancel webhook delivery", "delivery_id", d.ID, "reason", reason.Error(), "error", err)
		return
	}
	if !updated {
		return
	}
	if n.metrics != nil {
		n.metrics.WebhookDeliveriesTotal.Add(ctx, 1, metric.WithAttributes(
			attribute.String("status", domain.WebhookStatusCanceled),
			attribute.String("retry_policy", retryPolicyForDelivery(d)),
		))
	}
	n.logger.Info("webhook delivery canceled", "delivery_id", d.ID, "subscription_id", d.SubscriptionID, "reason", reason.Error())
}

// moveToSubscription puts back a claimed delivery whose subscription has another address now.
func (n *DeliveryWorker) moveToSubscription(ctx context.Context, d *domain.WebhookDelivery, now time.Time) {
	d.Status = domain.WebhookStatusPending
	d.NextRetryAt = &now
	updated, err := n.updateWebhookDelivery(ctx, d)
	if err != nil {
		n.logger.Error("failed to move webhook delivery to the address of its subscription", "delivery_id", d.ID, "error", err)
		return
	}
	if updated {
		n.logger.Info("webhook delivery moved to the address of its subscription", "delivery_id", d.ID, "subscription_id", d.SubscriptionID)
	}
}

func (n *DeliveryWorker) recordAndValidatePayloadSize(
	ctx context.Context,
	d *domain.WebhookDelivery,
	body []byte,
	now time.Time,
	span trace.Span,
) bool {
	payloadSize := int64(len(body))
	if n.metrics != nil {
		n.metrics.WebhookPayloadBytes.Record(ctx, payloadSize)
	}
	if n.maxPayloadBytes <= 0 || payloadSize <= n.maxPayloadBytes {
		return true
	}

	n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
	errMsg := fmt.Sprintf("payload too large: %d bytes exceeds max %d", payloadSize, n.maxPayloadBytes)
	n.recordFailure(ctx, d, now, false, errMsg)
	span.SetStatus(codes.Error, errMsg)
	return false
}

// storedResponseBody reads the part of an answer that the delivery keeps. The status decides what
// becomes of the delivery, so a body that breaks off or comes too late is kept as far as it came. The
// timeout of the request bounds the read. PostgreSQL stores neither a NUL nor invalid UTF-8 as text.
func storedResponseBody(body io.Reader) string {
	kept, _ := io.ReadAll(io.LimitReader(body, domain.MaxStoredWebhookResponseBytes))
	return strings.ToValidUTF8(strings.ReplaceAll(string(kept), "\x00", ""), "")
}

func closeDeliveryResponseBody(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyDrainBytes))
	_ = resp.Body.Close()
}

func (n *DeliveryWorker) checkDeliveryCircuit(
	ctx context.Context,
	d *domain.WebhookDelivery,
	now time.Time,
	span trace.Span,
) bool {
	if n.circuitBreaker == nil {
		return true
	}
	cbKey := breakerKey(deliveryTenantScope(*d), d.WebhookURL)
	canDeliver, err := n.circuitBreaker.CanDeliver(ctx, cbKey)
	if err != nil {
		n.logger.Warn("webhook circuit breaker check failed", "delivery_id", d.ID, "url_host", extractDomain(d.WebhookURL), "error", err)
		return true
	}
	if !canDeliver {
		n.deferCircuitBreakerRetry(ctx, d, now)
		span.SetStatus(codes.Error, "circuit breaker is open")
		return false
	}
	return true
}

func (n *DeliveryWorker) executeDeliveryRequest(
	ctx context.Context,
	d *domain.WebhookDelivery,
	req *http.Request,
	now time.Time,
	span trace.Span,
) (*http.Response, bool) {
	resp, err := n.client.Do(req)
	if err == nil {
		return resp, true
	}
	if aborted(ctx) {
		n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		span.SetStatus(codes.Error, errDeliveryAborted.Error())
		return nil, false
	}
	if n.circuitBreaker != nil {
		n.circuitBreaker.RecordFailure(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
	}
	errMsg := "http request: " + sanitizeHTTPClientError(err)
	n.recordFailure(ctx, d, now, true, errMsg)
	span.SetStatus(codes.Error, errMsg)
	return nil, false
}

func (n *DeliveryWorker) handleDeliveryResponse(
	ctx context.Context,
	d *domain.WebhookDelivery,
	now time.Time,
	retryPolicy string,
	statusCode int,
	retryAfter time.Duration,
	span trace.Span,
) {
	span.SetAttributes(attribute.Int("status_code", statusCode))
	d.LastStatusCode = &statusCode

	if statusCode < http.StatusOK {
		// A final response below 200 is a protocol fault, not an acknowledgement.
		n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		errMsg := fmt.Sprintf("unexpected informational status %d", statusCode)
		n.recordFailure(ctx, d, now, true, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return
	}
	if statusCode == http.StatusTooManyRequests {
		// The receiver is asking for less traffic, not reporting a fault: retry
		// after the longer of its Retry-After and our own backoff, and keep the
		// circuit breaker out of it.
		n.releaseCircuit(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		errMsg := fmt.Sprintf("rate limited: status %d", statusCode)
		n.recordFailureAfter(ctx, d, now, true, errMsg, retryAfter)
		span.SetStatus(codes.Error, errMsg)
		return
	}

	if statusCode >= http.StatusInternalServerError {
		if n.circuitBreaker != nil {
			n.circuitBreaker.RecordFailure(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		}
		errMsg := fmt.Sprintf("server error: status %d", statusCode)
		n.recordFailure(ctx, d, now, true, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return
	}
	if statusCode >= http.StatusBadRequest {
		n.circuitReachable(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		errMsg := fmt.Sprintf("client error: status %d", statusCode)
		n.recordFailure(ctx, d, now, false, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return
	}
	if statusCode >= http.StatusMultipleChoices {
		n.circuitReachable(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
		errMsg := fmt.Sprintf("redirect not followed: status %d", statusCode)
		n.recordFailure(ctx, d, now, false, errMsg)
		span.SetStatus(codes.Error, errMsg)
		return
	}

	n.markDeliverySucceeded(ctx, d, now, retryPolicy, span)
}

func (n *DeliveryWorker) markDeliverySucceeded(
	ctx context.Context,
	d *domain.WebhookDelivery,
	now time.Time,
	retryPolicy string,
	span trace.Span,
) {
	if n.circuitBreaker != nil {
		n.circuitBreaker.RecordSuccess(ctx, breakerKey(deliveryTenantScope(*d), d.WebhookURL))
	}
	d.Status = domain.WebhookStatusDelivered
	d.DeliveredAt = &now
	d.LastError = ""
	updated, err := n.updateWebhookDelivery(ctx, d)
	if err != nil {
		n.logger.Error("failed to mark webhook delivered", "delivery_id", d.ID, "error", err)
		span.SetStatus(codes.Error, "failed to persist delivered webhook")
		return
	}
	if !updated {
		n.logger.Warn("skipped webhook delivered update after lost claim", "delivery_id", d.ID)
		span.SetStatus(codes.Error, "webhook delivery claim lost before success update")
		return
	}
	if n.metrics != nil {
		n.metrics.WebhookDeliveriesTotal.Add(ctx, 1, metric.WithAttributes(
			attribute.String("status", "delivered"),
			attribute.String("retry_policy", retryPolicy),
		))
	}
	if d.EventTriggerID != "" {
		_ = n.store.UpdateEventTriggerNotifyStatus(ctx, d.EventTriggerID, "sent")
	}
	n.logger.Info("webhook delivered", "delivery_id", d.ID, "url_host", extractDomain(d.WebhookURL), "attempt", d.Attempts)
}

// recordFailure handles a failed delivery attempt. For retryable errors, schedules
// the next attempt with exponential backoff. For non-retryable errors or exhausted
// attempts, marks the delivery as dead (DLQ).
func (n *DeliveryWorker) recordFailure(ctx context.Context, d *domain.WebhookDelivery, now time.Time, retryable bool, errMsg string) {
	n.recordFailureAfter(ctx, d, now, retryable, errMsg, 0)
}

// recordFailureAfter is recordFailure with a receiver-requested minimum wait
// before the next attempt. The wait only lengthens the scheduled retry; it never
// shortens the policy backoff and never changes whether the delivery is dead.
//
//nolint:maintidx // the dead letter and retry writes of one claimed delivery stay together
func (n *DeliveryWorker) recordFailureAfter(ctx context.Context, d *domain.WebhookDelivery, now time.Time, retryable bool, errMsg string, minDelay time.Duration) {
	d.LastError = errMsg
	retryPolicy := retryPolicyForDelivery(d)
	dead := !retryable || deadletter.Exhausted(d.Attempts, d.MaxAttempts)
	metricStatus := "failed"
	if dead {
		metricStatus = "dead"
	}
	if n.metrics != nil {
		n.metrics.WebhookDeliveriesTotal.Add(ctx, 1, metric.WithAttributes(
			attribute.String("status", metricStatus),
			attribute.String("retry_policy", retryPolicy),
		))
	}

	// Non-retryable or exhausted → dead letter.
	if dead {
		d.Status = domain.WebhookStatusDead
		captureWebhookDeadLetter(ctx, d, retryable, errMsg)
		updated, err := n.updateWebhookDelivery(ctx, d)
		if err != nil {
			n.logger.Error("failed to dead-letter webhook", "delivery_id", d.ID, "error", err)
			return
		}
		if !updated {
			n.logger.Warn("skipped webhook dead-letter update after lost claim", "delivery_id", d.ID)
			return
		}
		if d.EventTriggerID != "" {
			_ = n.store.UpdateEventTriggerNotifyStatus(ctx, d.EventTriggerID, "failed")
		}
		n.logger.Error("webhook delivery dead-lettered",
			"delivery_id", d.ID, "url_host", extractDomain(d.WebhookURL),
			"attempts", d.Attempts, "max_attempts", d.MaxAttempts, "error", errMsg)
		return
	}

	backoff := max(backoffForRetryPolicy(retryPolicy, d.Attempts), minDelay)
	nextAttempt := now.Add(backoff)
	d.NextRetryAt = &nextAttempt
	d.Status = domain.WebhookStatusPending

	updated, err := n.updateWebhookDelivery(ctx, d)
	if err != nil {
		n.logger.Error("failed to schedule webhook retry", "delivery_id", d.ID, "error", err)
		return
	}
	if !updated {
		n.logger.Warn("skipped webhook retry update after lost claim", "delivery_id", d.ID)
		return
	}

	n.logger.Warn("webhook delivery failed, scheduled retry",
		"delivery_id", d.ID, "url_host", extractDomain(d.WebhookURL),
		"attempt", d.Attempts, "max_attempts", d.MaxAttempts,
		"next_attempt", nextAttempt, "error", errMsg)
}

func (n *DeliveryWorker) deferCircuitBreakerRetry(ctx context.Context, d *domain.WebhookDelivery, now time.Time) {
	d.LastError = "circuit breaker is open"
	wait := backoffForRetryPolicy(retryPolicyForDelivery(d), d.Attempts)
	if breaker, ok := n.circuitBreaker.(probingBreaker); ok {
		if open := breaker.OpenFor(breakerKey(deliveryTenantScope(*d), d.WebhookURL)); open > 0 {
			// Not before the breaker half-opens, and not all at that instant.
			wait = max(wait, open+jitterBackoff(open/jitterShare))
		}
	}
	nextAttempt := now.Add(wait)
	d.NextRetryAt = &nextAttempt
	d.Status = domain.WebhookStatusPending

	updated, err := n.updateWebhookDelivery(ctx, d)
	if err != nil {
		n.logger.Error("failed to defer webhook delivery for open circuit breaker", "delivery_id", d.ID, "error", err)
		return
	}
	if !updated {
		n.logger.Warn("skipped webhook circuit-breaker deferral after lost claim", "delivery_id", d.ID)
		return
	}
	n.logger.Warn("webhook delivery deferred because circuit breaker is open",
		"delivery_id", d.ID,
		"url_host", extractDomain(d.WebhookURL),
		"attempts", d.Attempts,
		"max_attempts", d.MaxAttempts,
		"next_attempt", nextAttempt,
	)
}

func captureWebhookDeadLetter(ctx context.Context, d *domain.WebhookDelivery, retryable bool, errMsg string) {
	if d == nil {
		return
	}
	capture := func(hub *sentry.Hub) {
		hub.WithScope(func(scope *sentry.Scope) {
			applyWebhookDeadLetterSentryScope(scope, d, retryable, errMsg)
			hub.CaptureMessage("webhook delivery dead-lettered: " + errMsg)
		})
	}
	if hub := sentry.GetHubFromContext(ctx); hub != nil {
		capture(hub)
		return
	}
	capture(sentry.CurrentHub())
}

func applyWebhookDeadLetterSentryScope(scope *sentry.Scope, d *domain.WebhookDelivery, retryable bool, errMsg string) {
	telemetry.ApplySentryRuntimeScope(scope, telemetry.SentryRuntime{
		Subsystem: telemetry.SubsystemWebhook,
	})
	telemetry.SetSentryTag(scope, telemetry.TagDeliveryID, d.ID)
	telemetry.SetSentryTag(scope, telemetry.TagRunID, d.RunID)
	telemetry.SetSentryTag(scope, telemetry.TagJobID, d.JobID)
	telemetry.SetSentryTag(scope, telemetry.TagProjectID, d.ProjectID)
	telemetry.SetSentryTag(scope, telemetry.TagOrgID, d.OrgID)
	telemetry.SetSentryTag(scope, telemetry.TagTriggerID, d.EventTriggerID)
	telemetry.SetSentryTag(scope, telemetry.TagSubscriptionID, d.SubscriptionID)
	telemetry.SetSentryTag(scope, telemetry.TagAttempt, strconv.Itoa(d.Attempts))
	telemetry.SetSentryTag(scope, telemetry.TagOperation, "dead_letter")
	scope.SetLevel(sentry.LevelWarning)
	scope.SetContext("webhook.delivery", sentry.Context{
		"delivery_id":        d.ID,
		"run_id":             d.RunID,
		"job_id":             d.JobID,
		"project_id":         d.ProjectID,
		"org_id":             d.OrgID,
		"event_trigger_id":   d.EventTriggerID,
		"subscription_id":    d.SubscriptionID,
		"webhook_url_domain": extractDomain(d.WebhookURL),
		"attempts":           d.Attempts,
		"max_attempts":       d.MaxAttempts,
		"retryable":          retryable,
		"retry_policy":       d.RetryPolicy,
		"last_status_code":   d.LastStatusCode,
		"error":              errMsg,
	})
	scope.SetFingerprint([]string{"webhook_dead_lettered"})
}

// syncCircuits reads the shared breaker state of a claim's endpoints before any
// of them is called.
func (n *DeliveryWorker) syncCircuits(ctx context.Context, deliveries []domain.WebhookDelivery) {
	breaker, ok := n.circuitBreaker.(syncingBreaker)
	if !ok {
		return
	}
	keys := make([]string, len(deliveries))
	for i := range deliveries {
		keys[i] = breakerKey(deliveryTenantScope(deliveries[i]), deliveries[i].WebhookURL)
	}
	breaker.Sync(ctx, keys)
}

func (n *DeliveryWorker) releaseCircuit(ctx context.Context, key string) {
	if breaker, ok := n.circuitBreaker.(probingBreaker); ok {
		breaker.Release(ctx, key)
	}
}

func (n *DeliveryWorker) circuitReachable(ctx context.Context, key string) {
	if breaker, ok := n.circuitBreaker.(probingBreaker); ok {
		breaker.Reachable(ctx, key)
	}
}

func aborted(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), errDeliveryAborted)
}

func (n *DeliveryWorker) updateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) (bool, error) {
	if d.ClaimToken != "" {
		if batch, ok := n.store.(batchOutcomeStore); ok {
			return n.outcomes.write(ctx, batch, d)
		}
	}
	if err := n.store.UpdateWebhookDelivery(ctx, d); err != nil {
		return false, err
	}
	return true, nil
}

func sanitizeHTTPClientError(err error) string {
	return httputil.SanitizeHTTPClientError(err)
}

// retryPolicyForDelivery is the delivery's own policy. A row that names none
// backs off exponentially.
func retryPolicyForDelivery(d *domain.WebhookDelivery) string {
	switch d.RetryPolicy {
	case domain.WebhookRetryPolicyExponential, domain.WebhookRetryPolicyLinear, domain.WebhookRetryPolicyFixed:
		return d.RetryPolicy
	default:
		return domain.WebhookRetryPolicyExponential
	}
}

const maxWebhookBackoff time.Duration = 30 * time.Minute

// fixedWebhookBackoff is the wait between attempts of the fixed retry policy.
const fixedWebhookBackoff = 5 * time.Second

func backoffForRetryPolicy(policy string, attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}

	var backoff time.Duration
	switch policy {
	case domain.WebhookRetryPolicyLinear:
		backoff = linearWebhookBackoff(attempts)
	case domain.WebhookRetryPolicyFixed:
		backoff = fixedWebhookBackoff
	default:
		backoff = exponentialWebhookBackoff(attempts)
	}

	if backoff > maxWebhookBackoff {
		backoff = maxWebhookBackoff
	}

	// Decorrelated jitter (+/- 20%) prevents thundering-herd retries when a
	// downstream goes down: without it, every failed delivery from the same
	// poll cycle reschedules at identical timestamps and DDoSes the
	// recovering endpoint in synchronized waves.
	return jitterBackoff(backoff)
}

func linearWebhookBackoff(attempts int) time.Duration {
	maxSeconds := int64(maxWebhookBackoff / time.Second)
	if attempts > int(maxSeconds/linearBackoffStepSeconds) {
		return maxWebhookBackoff
	}
	return cappedBackoffSeconds(int64(attempts) * linearBackoffStepSeconds)
}

func exponentialWebhookBackoff(attempts int) time.Duration {
	maxSeconds := int64(maxWebhookBackoff / time.Second)
	seconds := int64(1)
	for range attempts {
		if seconds > maxSeconds/5 {
			return maxWebhookBackoff
		}
		seconds *= 5
	}
	return cappedBackoffSeconds(seconds)
}

func cappedBackoffSeconds(seconds int64) time.Duration {
	maxSeconds := int64(maxWebhookBackoff / time.Second)
	if seconds > maxSeconds {
		seconds = maxSeconds
	}
	return time.Duration(seconds) * time.Second
}

// jitterBackoff applies a uniform +/- 20% jitter to a backoff duration. The
// fraction is intentionally bounded so the average stays at the configured
// value while breaking up retry synchronization.
func jitterBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	webhookRandMu.Lock()
	jitter := webhookRand.Int64N(int64(d) / jitterShare) // up to 20%
	sign := webhookRand.Int64N(2)
	webhookRandMu.Unlock()
	if sign == 0 {
		return d - time.Duration(jitter)
	}
	return d + time.Duration(jitter)
}

func extractDomain(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "unknown"
	}
	return u.Host
}

// replayKeyPrefix is the shared prefix for both the signed and unsigned
// replay-key derivations.
const replayKeyPrefix = "rk_"

// replayKeyHexLen bounds the HMAC hex output so the header stays small
// while retaining enough entropy (128 bits) to make collisions
// effectively impossible across a single subscription's delivery
// history.
const replayKeyHexLen = 32

const idempotencyKeyPrefix = "ik_"

var idempotencyKeySeparatorBytes = []byte{':'}

// ComputeReplayKey derives a subscriber-visible replay key that is
// stable across every retry of the same physical delivery row AND bound
// to the subscription's HMAC secret. Subscribers can verify the key by
// recomputing hmac_sha256(secret, delivery_id) and comparing the first
// replayKeyHexLen hex chars, which proves the key was produced by a
// party that holds the secret (i.e. our service) rather than leaking
// internal delivery ids in the clear.
//
// The key is deterministic in (secret, delivery_id) by construction, so
// no server-side persistence is required. Callers that do not have a
// subscription secret available should use ComputeReplayKeyUnsigned.
func ComputeReplayKey(secret []byte, deliveryID string) string {
	if deliveryID == "" {
		return ""
	}
	if len(secret) == 0 {
		return ComputeReplayKeyUnsigned(deliveryID)
	}
	s := hmacBegin(secret)
	writeHashString(s.hash, s, deliveryID)
	return encodeTruncatedKey(replayKeyPrefix, hmacEnd(s))
}

func ComputeIdempotencyKey(secret []byte, deliveryID string, attempt int) string {
	if deliveryID == "" || attempt < 1 {
		return ""
	}
	if len(secret) == 0 {
		return unsignedIdempotencyKey(deliveryID, attempt)
	}
	s := hmacBegin(secret)
	writeHashString(s.hash, s, deliveryID)
	_, _ = s.hash.Write(idempotencyKeySeparatorBytes)
	attemptBytes := strconv.AppendInt(s.stamp[:0], int64(attempt), 10)
	_, _ = s.hash.Write(attemptBytes)
	return encodeTruncatedKey(idempotencyKeyPrefix, hmacEnd(s))
}

// computeReplayKeyString is ComputeReplayKey for a string secret, without the
// []byte conversion of the secret on the delivery path.
func computeReplayKeyString(secret, deliveryID string) string {
	if deliveryID == "" {
		return ""
	}
	if secret == "" {
		return ComputeReplayKeyUnsigned(deliveryID)
	}
	s := hmacBeginString(secret)
	writeHashString(s.hash, s, deliveryID)
	return encodeTruncatedKey(replayKeyPrefix, hmacEnd(s))
}

// computeIdempotencyKeyString is ComputeIdempotencyKey for a string secret.
func computeIdempotencyKeyString(secret, deliveryID string, attempt int) string {
	if deliveryID == "" || attempt < 1 {
		return ""
	}
	if secret == "" {
		return unsignedIdempotencyKey(deliveryID, attempt)
	}
	s := hmacBeginString(secret)
	writeHashString(s.hash, s, deliveryID)
	_, _ = s.hash.Write(idempotencyKeySeparatorBytes)
	attemptBytes := strconv.AppendInt(s.stamp[:0], int64(attempt), 10)
	_, _ = s.hash.Write(attemptBytes)
	return encodeTruncatedKey(idempotencyKeyPrefix, hmacEnd(s))
}

func unsignedIdempotencyKey(deliveryID string, attempt int) string {
	var raw strings.Builder
	raw.Grow(len(deliveryID) + 1 + maxInt64Digits)
	raw.WriteString(deliveryID)
	raw.WriteByte(':')
	raw.WriteString(strconv.Itoa(attempt))
	return raw.String()
}

// ComputeReplayKeyUnsigned derives a deterministic replay key for
// deliveries where no subscription or job webhook secret is available.
// The returned key is stable across retries of the same underlying id but
// is NOT HMAC-bound; subscribers must treat it as an opaque replay
// discriminator rather than a proof of origin.
func ComputeReplayKeyUnsigned(id string) string {
	if id == "" {
		return ""
	}
	return replayKeyPrefix + id
}

// replayKeyFromDeliveryID is retained for back-compat with call sites
// that previously produced the unsigned form. New code should use
// ComputeReplayKey (subscription deliveries) or ComputeReplayKeyUnsigned
// (run-terminal deliveries) directly.
func replayKeyFromDeliveryID(deliveryID string) string {
	return ComputeReplayKeyUnsigned(deliveryID)
}
