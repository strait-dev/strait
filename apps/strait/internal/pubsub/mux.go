package pubsub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
	"strait/internal/telemetry"
)

// The node holds one pattern subscription for each of these groups and routes
// in process, so the number of Redis connections does not grow with the number
// of subscribers. A channel must match one pattern at most, or Redis delivers
// it twice. Control signals have their own connection so a flood of run output
// cannot delay a revocation.
var (
	controlPatterns = []string{"apikey:*", "worker:disconnect*", "strait:cachebus:*"}
	dataPatterns    = []string{
		"run:*", "run_stream:*", "worker:log:*", "event_trigger:*",
		"events:project:*", "workflow-run:*", "workflow:*",
	}
)

const (
	// ringSize is how many unread messages one subscriber holds on a data
	// channel.
	ringSize = 256
	// controlRingSize is the unread bound of the per-worker control channels:
	// key revocation and expiry signals and worker disconnects. They are
	// idempotent and few, and a gateway keeps three of them per worker stream,
	// so a smaller ring saves more than ten kilobytes per idle stream.
	controlRingSize = 16

	defaultHealthInterval = 2 * time.Second
	subscribeTimeout      = 2 * time.Second
	minReconnectDelay     = 50 * time.Millisecond
	maxReconnectDelay     = 2 * time.Second
)

var (
	errNotSubscribed = errors.New("redis subscription not established")
	errPublisherDone = errors.New("publisher closed")
)

// mux owns the subscription connections of one process.
type mux struct {
	client         *redis.Client
	healthInterval time.Duration
	taskHook       *tick.Hook

	mu     sync.Mutex
	closed bool
	// conns holds the two pattern groups under their names and, for a channel
	// no pattern covers, one connection under the channel itself.
	conns map[string]*patternConn
}

func newMux(client *redis.Client, o redisOptions) *mux {
	return &mux{client: client, healthInterval: o.healthInterval, taskHook: o.taskHook, conns: map[string]*patternConn{}}
}

func matchesAny(patterns []string, channel string) bool {
	return slices.ContainsFunc(patterns, func(pattern string) bool {
		// path.Match treats '*' as Redis does for names without '/'.
		ok, err := path.Match(pattern, channel)
		return err == nil && ok
	})
}

func (m *mux) subscribe(ctx context.Context, channel string) (*Subscription, error) {
	conn, r, err := m.attach(channel) //nolint:contextcheck // the shared connection outlives any one subscriber
	if err != nil {
		return nil, err
	}

	var once sync.Once
	closeRing := func() { once.Do(func() { m.detach(conn, r) }) }

	timer := time.NewTimer(subscribeTimeout)
	defer timer.Stop()
	select {
	case <-conn.readyCh():
	case <-ctx.Done():
		closeRing()
		return nil, fmt.Errorf("subscribe %s: %w", channel, ctx.Err())
	case <-timer.C:
		closeRing()
		return nil, fmt.Errorf("subscribe %s: %w", channel, errNotSubscribed)
	}

	stop := context.AfterFunc(ctx, closeRing)
	return &Subscription{
		Ch:          r.ch,
		reconnected: r.reconnected,
		overflowed:  r.overflowed,
		cancel: func() {
			stop()
			closeRing()
		},
	}, nil
}

// attach adds a ring for channel to the connection that carries it, starting
// the connection when it is the first.
func (m *mux) attach(channel string) (*patternConn, *ring, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, nil, errPublisherDone
	}

	name, patterns, channels := channel, []string(nil), []string{channel}
	switch {
	case matchesAny(controlPatterns, channel):
		name, patterns, channels = groupControl, controlPatterns, nil
	case matchesAny(dataPatterns, channel):
		name, patterns, channels = groupData, dataPatterns, nil
	}
	conn := m.conns[name]
	if conn == nil {
		conn = m.newPatternConn(name, patterns, channels)
		m.conns[name] = conn
	}
	r := conn.add(channel)
	return conn, r, nil
}

// detach removes a ring. A connection for a single channel ends with its last
// subscriber; the pattern connections stay for the life of the process.
//
//nolint:contextcheck,nolintlint // the subscriber has gone, and the wait for its connection must not end with it.
func (m *mux) detach(conn *patternConn, r *ring) {
	m.mu.Lock()
	empty := conn.remove(r)
	done := empty && conn.patterns == nil && m.conns[conn.name] == conn
	if done {
		delete(m.conns, conn.name)
	}
	m.mu.Unlock()
	if done {
		conn.stop()
	}
}

func (m *mux) close() {
	m.mu.Lock()
	m.closed = true
	conns := m.conns
	m.conns = map[string]*patternConn{}
	m.mu.Unlock()
	for _, conn := range conns {
		conn.stop()
		conn.closeRings()
	}
}

// patternConn is one supervised Redis subscription and its subscribers.
type patternConn struct {
	client         *redis.Client
	name           string
	patterns       []string
	channels       []string
	healthInterval time.Duration

	loops *tick.Scope

	mu    sync.RWMutex
	rings map[string]map[*ring]struct{}
	// ready is closed while Redis has confirmed the subscription.
	ready chan struct{}
	up    bool
}

func (m *mux) newPatternConn(name string, patterns, channels []string) *patternConn {
	c := &patternConn{
		client:         m.client,
		name:           name,
		patterns:       patterns,
		channels:       channels,
		healthInterval: m.healthInterval,
		loops:          tick.Open(tick.WithHook(context.Background(), m.taskHook), 1),
		rings:          map[string]map[*ring]struct{}{},
		ready:          make(chan struct{}),
	}
	c.loops.Go("redis-subscription", func(ctx context.Context) (tick.None, error) {
		c.supervise(ctx)
		return tick.None{}, nil
	})
	return c
}

// stop ends the subscription and waits for it. A second call is safe.
func (c *patternConn) stop() {
	c.loops.Cancel()
	if err := c.loops.Close(context.Background()); err != nil {
		slog.Error("redis subscription failed", "group", c.name, "error", err)
	}
}

// supervise keeps a subscription open until ctx ends. Any failure ends that
// subscription and starts a new one: go-redis would reconnect on its own
// without saying that messages were lost in between.
func (c *patternConn) supervise(ctx context.Context) {
	delay := minReconnectDelay
	lost := false
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	for ctx.Err() == nil {
		confirmed, err := c.receiveRecovered(ctx)
		c.markDown() //nolint:contextcheck // the down mark is recorded after the receive context failed
		if ctx.Err() != nil {
			return
		}
		if confirmed {
			delay = minReconnectDelay
		}
		if confirmed || !lost {
			// Once per outage, not once per attempt.
			slog.WarnContext(ctx, "redis subscription lost; resubscribing", "group", c.name, "error", err)
			lost = true
		}
		recordResubscribe(ctx, c.name)
		timer.Reset(delay/2 + rand.N(delay/2)) //nolint:gosec // jitter, not a secret
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		delay = min(2*delay, maxReconnectDelay)
	}
}

// errReceivePanicked is the failure of a subscription that panicked. The panic value
// stays in the log.
var errReceivePanicked = errors.New("subscription panicked")

// receiveRecovered is receive, with a panic as one more way for a connection to fail:
// the subscribers of the group get a new subscription and learn of the gap.
func (c *patternConn) receiveRecovered(ctx context.Context) (confirmed bool, err error) {
	if telemetry.RunRecovered("redis subscription", func() { confirmed, err = c.receive(ctx) }) {
		return false, errReceivePanicked
	}
	return confirmed, err
}

// receive subscribes and routes messages until the connection fails. The first
// result reports whether Redis ever confirmed the subscription.
//
//nolint:cyclop,gocognit,gocyclo // one case per message kind of the connection
func (c *patternConn) receive(ctx context.Context) (bool, error) {
	handshake := redisadapter.With(ctx, redisadapter.Subscribe)
	var sub *redis.PubSub
	if c.patterns != nil {
		sub = c.client.PSubscribe(handshake, c.patterns...)
	} else {
		sub = c.client.Subscribe(handshake, c.channels...)
	}
	// A blocked read does not notice a cancelled context; closing does.
	stop := context.AfterFunc(ctx, func() { _ = sub.Close() })
	defer func() {
		stop()
		_ = sub.Close()
	}()

	want := len(c.patterns) + len(c.channels)
	confirmations := 0
	pinged := false
	for {
		msg, err := sub.ReceiveTimeout(handshake, c.healthInterval)
		if err != nil {
			netErr, isNet := errors.AsType[net.Error](err)
			quiet := isNet && netErr.Timeout()
			// A quiet connection is asked once; a second quiet interval
			// means nothing is coming back.
			if !quiet || pinged || confirmations < want {
				return confirmations >= want, err
			}
			if err := sub.Ping(handshake); err != nil {
				return true, err
			}
			pinged = true
			continue
		}
		pinged = false
		switch m := msg.(type) {
		case *redis.Subscription:
			confirmations++
			switch {
			case confirmations == want:
				c.markUp(ctx)
			case confirmations > want:
				// go-redis replaced the connection underneath us.
				return true, errors.New("subscription was silently renewed")
			}
		case *redis.Message:
			c.route(ctx, m.Channel, []byte(m.Payload))
		}
	}
}

func (c *patternConn) readyCh() <-chan struct{} {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ready
}

// markUp publishes that messages flow again and tells every subscriber that was
// listening before that it may have missed some. It runs only after Redis has
// confirmed the new subscription, so that a subscriber that reloads on this
// signal cannot miss a later change.
func (c *patternConn) markUp(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.up = true
	close(c.ready)
	for _, rings := range c.rings {
		for r := range rings {
			if r.listened {
				notify(r.reconnected)
			}
			r.listened = true
		}
	}
	recordConnected(ctx, c.name, true)
}

func (c *patternConn) markDown() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.up {
		return
	}
	c.up = false
	c.ready = make(chan struct{})
	recordConnected(context.Background(), c.name, false)
}

func (c *patternConn) add(channel string) *ring {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := newRing(channel)
	r.listened = c.up
	if c.rings[channel] == nil {
		c.rings[channel] = map[*ring]struct{}{}
	}
	c.rings[channel][r] = struct{}{}
	return r
}

// remove closes a ring and reports whether none is left.
func (c *patternConn) remove(r *ring) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rings := c.rings[r.channel]; rings != nil {
		if _, held := rings[r]; held {
			delete(rings, r)
			close(r.ch)
		}
		if len(rings) == 0 {
			delete(c.rings, r.channel)
		}
	}
	return len(c.rings) == 0
}

func (c *patternConn) closeRings() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rings := range c.rings {
		for r := range rings {
			close(r.ch)
		}
	}
	c.rings = map[string]map[*ring]struct{}{}
}

func (c *patternConn) route(ctx context.Context, channel string, data []byte) {
	c.mu.RLock()
	dropped := 0
	for r := range c.rings[channel] {
		dropped += r.push(data)
	}
	c.mu.RUnlock()
	if dropped > 0 {
		recordDropped(ctx, c.name, dropped)
	}
}

// ring is the bounded queue of one subscriber. Its channel is the buffer: the
// connection's goroutine is the only sender, and it makes room by taking the
// oldest message back.
type ring struct {
	channel     string
	ch          chan []byte
	reconnected chan struct{}
	overflowed  chan struct{}
	// listened is set once the ring was attached to a confirmed subscription,
	// so a later confirmation is a gap for it. Guarded by patternConn.mu.
	listened bool
}

func newRing(channel string) *ring {
	return &ring{
		channel:     channel,
		ch:          make(chan []byte, ringCapacity(channel)),
		reconnected: make(chan struct{}, 1),
		overflowed:  make(chan struct{}, 1),
	}
}

// ringCapacity is the unread bound of a channel: small for the worker control
// channels (apikey:* and worker:disconnect*), full size for data and cachebus.
func ringCapacity(channel string) int {
	if strings.HasPrefix(channel, "apikey:") || strings.HasPrefix(channel, "worker:disconnect") {
		return controlRingSize
	}
	return ringSize
}

// push queues data, dropping the oldest messages when full, and returns how
// many it dropped. It never blocks.
func (r *ring) push(data []byte) int {
	dropped := 0
	for {
		select {
		case r.ch <- data:
			if dropped > 0 {
				notify(r.overflowed)
			}
			return dropped
		default:
		}
		select {
		case <-r.ch:
			dropped++
		default:
		}
	}
}

func notify(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}
