package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"strait/internal/wake"
)

// QueueWakeChannel is notified after a transaction that queued runs commits.
const QueueWakeChannel = wake.RunQueue

// reconnectBackoff defaults.
const defaultInitialDelay = time.Second

const defaultMaxReconnectDelay = 30 * time.Second

const defaultDegradedAfter = 30 * time.Second

// DegradedNotifier provides a channel that closes when the queue notifier
// enters degraded mode. Callers should re-invoke Degraded() after each
// recovery to obtain the fresh channel.
type DegradedNotifier interface {
	Degraded() <-chan struct{}
}

type QueueNotifier struct {
	// setupTimeout overrides notifySetupTimeout when set.
	setupTimeout time.Duration
	// pingInterval and pingTimeout override notifyPingInterval and
	// notifyPingTimeout when set.
	pingInterval  time.Duration
	pingTimeout   time.Duration
	databaseURL   string
	channel       string
	wake          chan struct{}
	initialDelay  time.Duration
	maxDelay      time.Duration
	degradedAfter time.Duration
	connect       queueNotifyConnector
	listen        func(context.Context) (bool, error)
	logger        *slog.Logger
	metrics       *QueueMetrics
	droppedCount  uint64
	reconnects    uint64
	// Time of the most recent successful LISTEN establishment.
	// Zero while no connection is live. Stored as UnixNano for lock-free
	// reads.
	lastConnectedUnixNano int64
	// degradedMu protects degradedCh against concurrent read/write races
	// between Degraded() (readers) and markDegraded()/DegradedReset() (writers).
	degradedMu sync.RWMutex
	// Aggressive-polling signal channel. When the notifier has been
	// disconnected longer than the configured threshold, this channel is
	// closed; workers that select on it can shorten their poll interval.
	degradedCh chan struct{}
	// degradedAt is when the open degraded episode began. degradedMu guards it.
	degradedAt time.Time
	// Degraded reset guard so we don't re-create the channel after every
	// transient hiccup.
	degradedOnce atomic.Bool
}

type queueNotifyConn interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	WaitForNotification(ctx context.Context) (*pgconn.Notification, error)
	Close(ctx context.Context) error
}

const (
	// notifySetupTimeout bounds connecting and issuing LISTEN.
	notifySetupTimeout = 15 * time.Second
	// notifyCloseTimeout bounds the goodbye to a connection that is being dropped.
	notifyCloseTimeout = 2 * time.Second
	// notifyPingInterval is how long the listener waits in silence before it
	// proves the connection alive. A peer that vanished without a reset leaves
	// the read blocked until TCP keepalive gives up, hours later, and every
	// wake in that window is lost to the poll interval.
	notifyPingInterval = 15 * time.Second
	// notifyPingTimeout bounds one ping.
	notifyPingTimeout = 5 * time.Second
)

type queueNotifyConnector func(context.Context, string) (queueNotifyConn, error)

func defaultQueueNotifyConnector(ctx context.Context, databaseURL string) (queueNotifyConn, error) {
	return pgx.Connect(ctx, databaseURL)
}

func NewQueueNotifier(databaseURL string, logger *slog.Logger) *QueueNotifier {
	if logger == nil {
		logger = slog.Default()
	}
	m, _ := Metrics() // nil on error; all accesses are nil-guarded

	return &QueueNotifier{
		databaseURL:   databaseURL,
		channel:       QueueWakeChannel,
		wake:          make(chan struct{}, 1),
		initialDelay:  defaultInitialDelay,
		maxDelay:      defaultMaxReconnectDelay,
		degradedAfter: defaultDegradedAfter,
		connect:       defaultQueueNotifyConnector,
		logger:        logger,
		metrics:       m,
		degradedCh:    make(chan struct{}),
	}
}

// ForChannel makes the notifier listen on another wake channel. Its wakes are
// left out of the queue's metrics.
func (n *QueueNotifier) ForChannel(channel string) *QueueNotifier {
	n.channel = channel
	n.metrics = nil
	return n
}

// Reconnects returns the cumulative number of LISTEN reconnects. Exposed
// for tests.
func (n *QueueNotifier) Reconnects() uint64 {
	return atomic.LoadUint64(&n.reconnects)
}

// ConnectionAge returns how long the current LISTEN connection has been
// live, or 0 if the notifier is disconnected.
func (n *QueueNotifier) ConnectionAge() time.Duration {
	t := atomic.LoadInt64(&n.lastConnectedUnixNano)
	if t == 0 {
		return 0
	}
	return time.Since(time.Unix(0, t))
}

// Degraded returns a channel that is closed once the notifier has been
// disconnected longer than the aggressive-polling threshold. Workers can
// select on it to shorten their poll interval while the notifier is out.
// Once the notifier successfully reconnects, callers should call
// DegradedReset to get a fresh channel.
func (n *QueueNotifier) Degraded() <-chan struct{} {
	n.degradedMu.RLock()
	ch := n.degradedCh
	n.degradedMu.RUnlock()
	return ch
}

// MarkDegradedForTest is an exported wrapper around markDegraded for use by
// external test packages. Production callers should not use this.
func (n *QueueNotifier) MarkDegradedForTest() { n.markDegraded() }

// DegradedReset replaces the degraded channel with a fresh one after a
// successful reconnect. Safe to call concurrently; reuses the same field.
//
//nolint:contextcheck,nolintlint // the episode histogram belongs to no request
func (n *QueueNotifier) DegradedReset() {
	n.degradedMu.Lock()
	defer n.degradedMu.Unlock()
	if n.degradedOnce.Load() {
		n.degradedCh = make(chan struct{})
		n.degradedOnce.Store(false)
		if n.metrics != nil {
			n.metrics.NotifyDegradedDurationSeconds.Record(context.Background(), time.Since(n.degradedAt).Seconds())
		}
	}
}

// DroppedNotifications returns the total wake notifications dropped because
// the wake channel was full. Exposed for tests.
func (n *QueueNotifier) DroppedNotifications() uint64 {
	return atomic.LoadUint64(&n.droppedCount)
}

func (n *QueueNotifier) Wake() <-chan struct{} {
	return n.wake
}

//nolint:cyclop // reconnect, degrade and backoff stay on one notification path
func (n *QueueNotifier) Run(ctx context.Context) {
	var attempt int
	// If a disconnect lasts longer than this, the notifier flips into
	// degraded mode and closes Degraded() so workers can tighten their
	// poll interval.
	degradedThreshold := n.degradedAfter
	if degradedThreshold <= 0 {
		degradedThreshold = defaultDegradedAfter
	}
	var disconnectStart time.Time
	listen := n.listen
	if listen == nil {
		listen = n.listenLoop
	}
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return
		}

		connected, err := listen(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}

		// Reset backoff after a successful connection that was later lost,
		// so that transient disconnects do not accumulate delay.
		if connected {
			attempt = 0
			n.recordReconnect(ctx)
		}

		now := time.Now()
		disconnectStart = disconnectStartForFailedListen(disconnectStart, connected, now)
		n.degradeAfter(disconnectStart, now, degradedThreshold)

		delay := n.backoffDelay(attempt)
		n.logger.Warn("queue notifier disconnected",
			"channel", n.channel, "error", err,
			"reconnect_delay", delay, "attempt", attempt+1,
		)
		attempt++

		timer.Reset(delay)
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		// If the loop successfully connects on the next iteration it
		// will clear disconnectStart through listenLoop's first success.
	}
}

func (n *QueueNotifier) recordReconnect(ctx context.Context) {
	atomic.AddUint64(&n.reconnects, 1)
	if n.metrics != nil {
		n.metrics.NotifyReconnects.Add(ctx, 1)
	}
	n.DegradedReset()
}

// degradeAfter enters degraded mode once a disconnect that did not just start has
// lasted longer than threshold.
func (n *QueueNotifier) degradeAfter(disconnectStart, now time.Time, threshold time.Duration) {
	if !disconnectStart.Equal(now) && time.Since(disconnectStart) > threshold {
		n.markDegraded()
		n.logger.Warn("queue notifier degraded: aggressive polling engaged",
			"disconnected_for", time.Since(disconnectStart),
		)
	}
}

// markDegraded closes degradedCh so receivers wake up. Idempotent.
func (n *QueueNotifier) markDegraded() {
	n.degradedMu.Lock()
	defer n.degradedMu.Unlock()
	if n.degradedOnce.CompareAndSwap(false, true) {
		n.degradedAt = time.Now()
		close(n.degradedCh)
	}
}

func (n *QueueNotifier) markListenConnected() {
	atomic.StoreInt64(&n.lastConnectedUnixNano, time.Now().UnixNano())
	n.DegradedReset()
}

func disconnectStartForFailedListen(previous time.Time, connected bool, now time.Time) time.Time {
	if connected || previous.IsZero() {
		return now
	}
	return previous
}

// backoffDelay returns an exponential backoff duration with jitter for
// the given attempt, capped at maxDelay. Resets to initialDelay on
// attempt 0.
func (n *QueueNotifier) backoffDelay(attempt int) time.Duration {
	base := float64(n.initialDelay) * math.Pow(2, float64(attempt))
	if base > float64(n.maxDelay) {
		base = float64(n.maxDelay)
	}
	// Add jitter: 75% - 125% of base. Weak randomness is fine for backoff timing.
	const jitterFloor, jitterSpread = 0.75, 0.5
	jitter := jitterFloor + rand.Float64()*jitterSpread //nolint:gosec // G404: jitter does not need cryptographic randomness
	return time.Duration(base * jitter)
}

func (n *QueueNotifier) pingEvery() time.Duration {
	if n.pingInterval > 0 {
		return n.pingInterval
	}
	return notifyPingInterval
}

func (n *QueueNotifier) pingDeadline() time.Duration {
	if n.pingTimeout > 0 {
		return n.pingTimeout
	}
	return notifyPingTimeout
}

// ping proves the listening connection answers. A connection that does not is
// given up so Run reconnects.
func (n *QueueNotifier) ping(ctx context.Context, conn queueNotifyConn) error {
	pingCtx, cancel := context.WithTimeout(ctx, n.pingDeadline())
	defer cancel()
	if _, err := conn.Exec(pingCtx, "SELECT 1"); err != nil {
		if n.metrics != nil {
			n.metrics.NotifyPingFailures.Add(ctx, 1)
		}
		return fmt.Errorf("ping listener: %w", err)
	}
	return nil
}

// deliverWake hands one wake to the readers, or counts it as dropped when one is
// already pending: a pending wake makes the readers look at the queue anyway.
func (n *QueueNotifier) deliverWake(ctx context.Context) {
	select {
	case n.wake <- struct{}{}:
		if n.metrics != nil {
			n.metrics.NotifyWakeDelivered.Add(ctx, 1)
		}
	default:
		atomic.AddUint64(&n.droppedCount, 1)
		if n.metrics != nil {
			n.metrics.NotifyDropped.Add(ctx, 1)
		}
		n.logger.Debug("queue wake notification dropped (channel full)", "channel", n.channel)
	}
}

// setupDeadline is how long connecting and LISTEN get.
func (n *QueueNotifier) setupDeadline() time.Duration {
	if n.setupTimeout > 0 {
		return n.setupTimeout
	}
	return notifySetupTimeout
}

// listenLoop connects to Postgres and listens for notifications. It returns
// a boolean indicating whether the connection was successfully established
// (true) and the error that caused the loop to exit.
func (n *QueueNotifier) listenLoop(ctx context.Context) (connected bool, err error) {
	connect := n.connect
	if connect == nil {
		connect = defaultQueueNotifyConnector
	}
	// A server that accepts the connection and then goes quiet must not park the
	// notifier before its first wake: connecting and listening get a deadline.
	setupCtx, cancelSetup := context.WithTimeout(ctx, n.setupDeadline())
	defer cancelSetup()
	conn, err := connect(setupCtx, n.databaseURL)
	if err != nil {
		return false, fmt.Errorf("connect notifier: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), notifyCloseTimeout)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	listenSQL := "LISTEN " + n.channel
	if _, err := conn.Exec(setupCtx, listenSQL); err != nil {
		return false, fmt.Errorf("listen on %s: %w", n.channel, err)
	}
	cancelSetup()

	n.markListenConnected()
	n.logger.Info("queue notifier listening", "channel", n.channel)

	// Notifications sent while no connection listened are gone. One wake after
	// every LISTEN makes the readers look at the queue once, so a wake missed
	// across a reconnect costs a read and not a poll interval.
	if n.metrics != nil {
		n.metrics.NotifyCatchUpWakes.Add(ctx, 1)
	}
	n.deliverWake(ctx)
	return true, n.receiveWakes(ctx, conn)
}

// receiveWakes wakes the readers for each notification on conn and pings it when
// it has been quiet. It returns the error that ends the connection.
func (n *QueueNotifier) receiveWakes(ctx context.Context, conn queueNotifyConn) error {
	for {
		waitCtx, cancelWait := context.WithTimeout(ctx, n.pingEvery())
		notification, err := conn.WaitForNotification(waitCtx)
		cancelWait()
		if err != nil {
			if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				if pingErr := n.ping(ctx, conn); pingErr != nil {
					return pingErr
				}
				continue
			}
			return fmt.Errorf("wait for notification: %w", err)
		}
		if notification == nil || notification.Channel != n.channel {
			continue
		}
		n.deliverWake(ctx)
	}
}
