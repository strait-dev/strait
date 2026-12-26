package webhook

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	straitcrypto "strait/internal/crypto"
)

const (
	defaultWebhookFailureThreshold = 5
	defaultWebhookFailureWindow    = time.Minute
	defaultWebhookOpenDuration     = time.Minute

	// webhookCircuitProbeDeadline frees the probe slot of a probe that never
	// reports. It is longer than the longest attempt.
	webhookCircuitProbeDeadline = 30 * time.Second
	// webhookCircuitSyncInterval is how old a node's reading of the shared open
	// state may get before the next claim reads it again.
	webhookCircuitSyncInterval = time.Second
	// webhookCircuitStoreBackoff is how long a node leaves the shared store
	// alone after a failed call, so an outage does not slow every claim.
	webhookCircuitStoreBackoff = 5 * time.Second
	// webhookCircuitIdleAfter is when an endpoint with nothing worth keeping is
	// forgotten.
	webhookCircuitIdleAfter = 5 * time.Minute
)

// WebhookCircuitBreaker decides whether an endpoint is worth calling.
type WebhookCircuitBreaker interface {
	CanDeliver(ctx context.Context, url string) (bool, error)
	RecordSuccess(ctx context.Context, url string)
	RecordFailure(ctx context.Context, url string)
}

// syncingBreaker reads the shared state of many endpoints at once, before their
// deliveries start.
type syncingBreaker interface {
	Sync(ctx context.Context, keys []string)
}

var _ WebhookCircuitBreaker = (*RedisWebhookCircuitBreaker)(nil)

// probingBreaker has a half-open state: an admitted delivery must report how it
// ended even when that is neither a success nor a failure.
type probingBreaker interface {
	// Release reports an outcome that says nothing about the endpoint.
	Release(ctx context.Context, url string)
	// Reachable reports an answer that is not a success but proves the endpoint
	// is up.
	Reachable(ctx context.Context, url string)
	// OpenFor is how long the breaker stays open, or zero.
	OpenFor(url string) time.Duration
}

type circuitState uint8

const (
	circuitClosed circuitState = iota
	circuitOpen
	circuitHalfOpen
)

type endpointCircuit struct {
	state     circuitState
	failures  []time.Time // within the window, oldest first
	openUntil time.Time
	probeAt   time.Time // zero when no probe is out
	syncedAt  time.Time
	usedAt    time.Time
}

// RedisWebhookCircuitBreaker keeps one breaker per endpoint in this process.
// Only the fact that a breaker is open is shared through Redis, so a delivery to
// a healthy endpoint costs no round trip, and a Redis outage leaves each node
// with its own breaker.
type RedisWebhookCircuitBreaker struct {
	shared           sharedCircuitStore // nil without Redis
	enabled          bool
	failureThreshold int
	failureWindow    time.Duration
	openDuration     time.Duration
	now              func() time.Time

	mu           sync.Mutex
	endpoints    map[string]*endpointCircuit
	sweptAt      time.Time
	storeRetryAt time.Time
}

type RedisWebhookCircuitBreakerOption func(*RedisWebhookCircuitBreaker)

func WithWebhookCircuitBreakerThreshold(threshold int) RedisWebhookCircuitBreakerOption {
	return func(cb *RedisWebhookCircuitBreaker) {
		if threshold > 0 {
			cb.failureThreshold = threshold
		}
	}
}

func WithWebhookCircuitBreakerWindow(window time.Duration) RedisWebhookCircuitBreakerOption {
	return func(cb *RedisWebhookCircuitBreaker) {
		if window > 0 {
			cb.failureWindow = window
		}
	}
}

func WithWebhookCircuitBreakerOpenDuration(openDuration time.Duration) RedisWebhookCircuitBreakerOption {
	return func(cb *RedisWebhookCircuitBreaker) {
		if openDuration > 0 {
			cb.openDuration = openDuration
		}
	}
}

// NewRedisWebhookCircuitBreaker builds the breaker. A nil client keeps all state
// in this process.
func NewRedisWebhookCircuitBreaker(client *redis.Client, enabled bool, opts ...RedisWebhookCircuitBreakerOption) *RedisWebhookCircuitBreaker {
	cb := &RedisWebhookCircuitBreaker{
		enabled:          enabled,
		failureThreshold: defaultWebhookFailureThreshold,
		failureWindow:    defaultWebhookFailureWindow,
		openDuration:     defaultWebhookOpenDuration,
		now:              time.Now,
		endpoints:        make(map[string]*endpointCircuit),
	}
	if client != nil {
		cb.shared = redisCircuitStore{client: client}
	}
	for _, opt := range opts {
		opt(cb)
	}
	return cb
}

// CanDeliver reports whether a request may go to the endpoint now. After the
// open period it admits one probe and refuses the rest until the probe reports.
// It reads only this process's state; see Sync.
func (cb *RedisWebhookCircuitBreaker) CanDeliver(ctx context.Context, url string) (bool, error) {
	if !cb.tracks(url) {
		return true, nil
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	endpoint, ok := cb.endpoints[url]
	if !ok {
		return true, nil
	}
	now := cb.now()
	endpoint.usedAt = now
	if endpoint.state == circuitOpen {
		if now.Before(endpoint.openUntil) {
			return false, nil
		}
		endpoint.state = circuitHalfOpen
		endpoint.probeAt = time.Time{}
		recordBreakerTransition(ctx, "half_open")
	}
	if endpoint.state == circuitHalfOpen {
		if !endpoint.probeAt.IsZero() && now.Sub(endpoint.probeAt) < webhookCircuitProbeDeadline {
			return false, nil
		}
		endpoint.probeAt = now
	}
	return true, nil
}

// RecordSuccess closes the breaker and forgets its failures.
func (cb *RedisWebhookCircuitBreaker) RecordSuccess(ctx context.Context, url string) {
	if !cb.tracks(url) {
		return
	}

	cb.mu.Lock()
	endpoint, ok := cb.endpoints[url]
	if !ok {
		cb.mu.Unlock()
		return
	}
	wasClosed := endpoint.state == circuitClosed
	cb.closeLocked(endpoint)
	cb.mu.Unlock()

	if !wasClosed {
		cb.publishClosed(ctx, url)
	}
}

// Reachable closes a half-open breaker. A closed breaker keeps its count.
func (cb *RedisWebhookCircuitBreaker) Reachable(ctx context.Context, url string) {
	if !cb.tracks(url) {
		return
	}

	cb.mu.Lock()
	endpoint, ok := cb.endpoints[url]
	if !ok || endpoint.state != circuitHalfOpen {
		cb.mu.Unlock()
		return
	}
	cb.closeLocked(endpoint)
	cb.mu.Unlock()

	cb.publishClosed(ctx, url)
}

// Release frees the probe slot so the next delivery probes.
func (cb *RedisWebhookCircuitBreaker) Release(_ context.Context, url string) {
	if !cb.tracks(url) {
		return
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if endpoint, ok := cb.endpoints[url]; ok && endpoint.state == circuitHalfOpen {
		endpoint.probeAt = time.Time{}
	}
}

// RecordFailure counts a failure of a closed breaker, opening it at the
// threshold, and reopens a half-open one.
func (cb *RedisWebhookCircuitBreaker) RecordFailure(ctx context.Context, url string) {
	if !cb.tracks(url) {
		return
	}

	cb.mu.Lock()
	now := cb.now()
	cb.sweepLocked(now)
	endpoint := cb.endpointLocked(url)
	endpoint.usedAt = now

	opened := false
	switch endpoint.state {
	case circuitClosed:
		endpoint.failures = append(recentFailures(endpoint.failures, now.Add(-cb.failureWindow)), now)
		opened = len(endpoint.failures) >= cb.failureThreshold
	case circuitHalfOpen:
		opened = true
	case circuitOpen:
		// A request sent before the breaker opened. It adds nothing.
	}
	if opened {
		cb.openLocked(endpoint, now.Add(cb.openDuration))
	}
	cb.mu.Unlock()

	if !opened {
		return
	}
	recordBreakerTransition(ctx, "open")
	cb.callStore(ctx, "set_open", func(storeCtx context.Context) error {
		return cb.shared.setOpen(storeCtx, openKey(url), cb.openDuration)
	})
}

// OpenFor returns how long the breaker of url stays open.
func (cb *RedisWebhookCircuitBreaker) OpenFor(url string) time.Duration {
	if !cb.tracks(url) {
		return 0
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	endpoint, ok := cb.endpoints[url]
	if !ok || endpoint.state != circuitOpen {
		return 0
	}
	return max(endpoint.openUntil.Sub(cb.now()), 0)
}

// EndpointCounts returns how many endpoints this node holds open and how many
// it will let one probe through to. Closed endpoints are not counted.
func (cb *RedisWebhookCircuitBreaker) EndpointCounts() (open, halfOpen int64) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.now()
	for _, endpoint := range cb.endpoints {
		switch {
		case endpoint.state == circuitOpen && now.Before(endpoint.openUntil):
			open++
		case endpoint.state != circuitClosed:
			halfOpen++
		}
	}
	return open, halfOpen
}

// Sync opens the closed breakers among keys that another node has opened. It
// reads every key not read recently in one round trip.
func (cb *RedisWebhookCircuitBreaker) Sync(ctx context.Context, keys []string) {
	if !cb.enabled || cb.shared == nil {
		return
	}

	due := cb.dueForSync(keys)
	if len(due) == 0 {
		return
	}
	sharedKeys := make([]string, len(due))
	for i, key := range due {
		sharedKeys[i] = openKey(key)
	}

	var ttls []time.Duration
	cb.callStore(ctx, "read", func(storeCtx context.Context) error {
		var err error
		ttls, err = cb.shared.openTTLs(storeCtx, sharedKeys)
		return err
	})
	if len(ttls) != len(due) {
		return
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.now()
	for i, ttl := range ttls {
		if ttl <= 0 {
			continue
		}
		endpoint := cb.endpointLocked(due[i])
		if endpoint.state != circuitClosed {
			continue
		}
		cb.openLocked(endpoint, now.Add(ttl))
		recordBreakerTransition(ctx, "open")
	}
}

// dueForSync returns the distinct keys whose shared state is stale and marks
// them read, or nothing while the store is backing off.
func (cb *RedisWebhookCircuitBreaker) dueForSync(keys []string) []string {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.now()
	if now.Before(cb.storeRetryAt) {
		return nil
	}
	cb.sweepLocked(now)

	var due []string
	for _, key := range keys {
		if key == "" {
			continue
		}
		endpoint := cb.endpointLocked(key)
		endpoint.usedAt = now
		if !endpoint.syncedAt.IsZero() && now.Sub(endpoint.syncedAt) < webhookCircuitSyncInterval {
			continue
		}
		endpoint.syncedAt = now
		due = append(due, key)
	}
	return due
}

func (cb *RedisWebhookCircuitBreaker) publishClosed(ctx context.Context, url string) {
	recordBreakerTransition(ctx, "closed")
	cb.callStore(ctx, "clear_open", func(storeCtx context.Context) error {
		return cb.shared.clearOpen(storeCtx, openKey(url))
	})
}

// callStore runs one best-effort call to the shared store. A failure is counted
// and pauses further calls; the local breaker already holds the decision.
func (cb *RedisWebhookCircuitBreaker) callStore(ctx context.Context, operation string, call func(context.Context) error) {
	if cb.shared == nil {
		return
	}

	cb.mu.Lock()
	paused := cb.now().Before(cb.storeRetryAt)
	cb.mu.Unlock()
	if paused {
		return
	}

	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), webhookCircuitStoreTimeout)
	defer cancel()
	if err := call(storeCtx); err != nil {
		recordBreakerStoreError(ctx, operation)
		cb.mu.Lock()
		cb.storeRetryAt = cb.now().Add(webhookCircuitStoreBackoff)
		cb.mu.Unlock()
	}
}

func (cb *RedisWebhookCircuitBreaker) endpointLocked(url string) *endpointCircuit {
	endpoint, ok := cb.endpoints[url]
	if !ok {
		endpoint = &endpointCircuit{}
		cb.endpoints[url] = endpoint
	}
	return endpoint
}

func (cb *RedisWebhookCircuitBreaker) openLocked(endpoint *endpointCircuit, until time.Time) {
	endpoint.state = circuitOpen
	endpoint.openUntil = until
	endpoint.probeAt = time.Time{}
	endpoint.failures = nil
}

func (cb *RedisWebhookCircuitBreaker) closeLocked(endpoint *endpointCircuit) {
	endpoint.state = circuitClosed
	endpoint.openUntil = time.Time{}
	endpoint.probeAt = time.Time{}
	endpoint.failures = nil
}

// sweepLocked drops endpoints that have not been used for a while and are not
// open, so the map follows the endpoints that are in use.
func (cb *RedisWebhookCircuitBreaker) sweepLocked(now time.Time) {
	if now.Sub(cb.sweptAt) < webhookCircuitIdleAfter {
		return
	}
	cb.sweptAt = now
	for url, endpoint := range cb.endpoints {
		if now.Sub(endpoint.usedAt) >= webhookCircuitIdleAfter && !now.Before(endpoint.openUntil) {
			delete(cb.endpoints, url)
		}
	}
}

func recentFailures(failures []time.Time, cutoff time.Time) []time.Time {
	for len(failures) > 0 && !failures[0].After(cutoff) {
		failures = failures[1:]
	}
	return failures
}

func (cb *RedisWebhookCircuitBreaker) tracks(url string) bool {
	return cb.enabled && url != ""
}

func hashURL(url string) string {
	sum := straitcrypto.SHA256String(url)
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum[:])
	return string(out[:])
}
