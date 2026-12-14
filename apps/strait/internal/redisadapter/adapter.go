// Package redisadapter bounds what a Redis failure can cost. It is a go-redis
// hook, so every command of the shared client gets a deadline and a circuit
// breaker, and each caller names the Use that says what it does when Redis does
// not answer.
package redisadapter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/redis/go-redis/v9"
)

var (
	// ErrUnavailable is the error of a command the breaker did not send to Redis.
	ErrUnavailable = errors.New("redis unavailable: circuit breaker open")
	// ErrBusy is the error of a command that found no free connection in time. It was not sent, and
	// it says nothing about Redis.
	ErrBusy = errors.New("redis not asked: every connection of this process stayed in use")
)

// Defaults of Config.
const (
	DefaultCallTimeout        = 50 * time.Millisecond
	DefaultGuardedCallTimeout = 500 * time.Millisecond
	DefaultPatientCallTimeout = 3 * time.Second
	DefaultFailures           = 5
	DefaultCooldown           = time.Second
)

// Breaker states as State reports them.
const (
	StateClosed   = "closed"
	StateHalfOpen = "half_open"
	StateOpen     = "open"
)

// Config sizes the deadlines and the breaker. Zero values take the defaults.
type Config struct {
	// CallTimeout bounds a call a request waits on and can do without.
	CallTimeout time.Duration
	// GuardedCallTimeout bounds a call whose failure denies a request.
	GuardedCallTimeout time.Duration
	// PatientCallTimeout bounds a call whose failure would weaken a security
	// control: the client's read timeout, which is all that bounded it before.
	PatientCallTimeout time.Duration
	// Failures is how many consecutive failed calls open a breaker.
	Failures int
	// Cooldown is how long an open breaker waits before it probes Redis.
	Cooldown time.Duration
	// Connections is the size of the client's pool. A command waits for one of them before its
	// deadline begins, for as long as the deadline at most. With zero it waits in the client, where
	// the wait counts as time Redis took. One of them is kept for the ConnectionLimit calls: a worker
	// must not be refused because others are busy here.
	Connections int
}

// Adapter is the redis.Hook that applies deadlines and breakers. The
// deadline classes have their own breakers, so a Redis that is only slow does
// not take the slower calls down with the cheap ones.
type Adapter struct {
	timeouts [classCount]time.Duration
	breakers [classCount]*guard.Breaker
	// gated runs a call under the breaker of its class. It is wrapped once, here, so that a command
	// costs no closure for it.
	gated [classCount]func(context.Context) (struct{}, error)
	// turns holds a token for each call that has a connection, and kept the one for a call of a use
	// that has a connection kept. Both are nil without Config.Connections.
	turns, kept chan struct{}
}

var _ redis.Hook = (*Adapter)(nil)

// New returns an adapter with closed breakers.
func New(cfg Config) *Adapter {
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = DefaultCallTimeout
	}
	if cfg.GuardedCallTimeout <= 0 {
		cfg.GuardedCallTimeout = DefaultGuardedCallTimeout
	}
	if cfg.PatientCallTimeout <= 0 {
		cfg.PatientCallTimeout = DefaultPatientCallTimeout
	}
	if cfg.Failures <= 0 {
		cfg.Failures = DefaultFailures
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = DefaultCooldown
	}
	a := &Adapter{timeouts: [classCount]time.Duration{
		classFast:       cfg.CallTimeout,
		classGuarded:    cfg.GuardedCallTimeout,
		classPatient:    cfg.PatientCallTimeout,
		classBackground: cfg.GuardedCallTimeout,
	}}
	if cfg.Connections > 0 {
		a.turns = make(chan struct{}, max(cfg.Connections-1, 1))
		a.kept = make(chan struct{}, 1)
	}
	for c := range classCount {
		a.breakers[c] = newBreaker(c, cfg)
		a.gated[c] = a.breakers[c].Wrap(runCall)
	}
	return a
}

func newBreaker(c class, cfg Config) *guard.Breaker {
	return guard.NewBreaker(guard.BreakerPolicy{
		Failures: cfg.Failures,
		Cooldown: max(cfg.Cooldown, time.Microsecond), // the shortest one a breaker takes
		OnChange: func(_, to guard.BreakerState) {
			recordBreakerState(c, stateName(to))
			switch to {
			case guard.BreakerOpen:
				slog.Warn("redis circuit breaker opened", "class", c.String())
			case guard.BreakerClosed:
				slog.Info("redis circuit breaker closed", "class", c.String())
			case guard.BreakerTrial:
			}
		},
	})
}

// State is the breaker state that calls made for use meet.
func (a *Adapter) State(use Use) string {
	return stateName(a.breakers[use.class].State())
}

// DialHook implements redis.Hook.
func (a *Adapter) DialHook(next redis.DialHook) redis.DialHook { return next }

// ProcessHook implements redis.Hook.
func (a *Adapter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		sent, err := a.call(ctx, func(ctx context.Context) error { return next(ctx, cmd) })
		if !sent {
			cmd.SetErr(err)
		}
		return err
	}
}

// ProcessPipelineHook implements redis.Hook.
func (a *Adapter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		sent, err := a.call(ctx, func(ctx context.Context) error { return next(ctx, cmds) })
		if !sent {
			for _, cmd := range cmds {
				cmd.SetErr(err)
			}
		}
		return err
	}
}

// insideKey marks the context of a call the adapter is already running.
// go-redis sends the handshake of a new connection through the hooks with the
// context of the command that needed it; gating that again would reject the
// probe's own handshake and keep the breaker open for good.
type insideKey struct{}

// call is one command or pipeline on its way through the breaker. It is the context of the command as
// well, marked with insideKey, which saves the context that would carry the mark.
type call struct {
	context.Context //nolint:containedctx // the call is the context that its command runs under

	adapter *Adapter
	use     Use
	send    func(context.Context) error
	// admitted is true once the breaker let the call pass, and sent once it left this process.
	admitted, sent bool
	// err is what the caller gets. The breaker gets a verdict instead, see run.
	err error
}

// Value implements context.Context.
func (c *call) Value(key any) any {
	if key == (insideKey{}) {
		return true
	}
	return c.Context.Value(key)
}

// What run tells the breaker besides nil, which means that Redis answered.
var (
	errNoAnswer = errors.New("redis did not answer")
	// errNoNews is for a call that says nothing about Redis. The breaker does not count it.
	errNoNews = tick.ErrNotStarted
)

// call sends under the deadline and the breaker of the use in ctx. sent is false for a command that
// never left this process.
func (a *Adapter) call(ctx context.Context, send func(context.Context) error) (sent bool, err error) {
	if ctx.Value(insideKey{}) != nil {
		return true, send(ctx)
	}
	c := &call{Context: ctx, adapter: a, use: useFrom(ctx), send: send}
	if c.use.ungated {
		_ = c.run() //nolint:contextcheck // c is the context
		return c.sent, c.err
	}
	//nolint:contextcheck // c is ctx with a mark on it
	_, _ = a.gated[c.use.class](c) // the error is the verdict of run, and c has the one of the caller
	if !c.admitted {
		return false, reject(ctx, c.use)
	}
	return c.sent, c.err
}

// runCall is what the breakers run. Its context is the call itself.
func runCall(ctx context.Context) (struct{}, error) {
	c, ok := ctx.(*call)
	if !ok {
		return struct{}{}, fmt.Errorf("redis adapter: %T is not a call", ctx)
	}
	return struct{}{}, c.run() //nolint:contextcheck // c is the context
}

// run sends the call, sets sent and err, and returns its verdict on Redis.
func (c *call) run() error {
	c.admitted = true
	a, use, breaker := c.adapter, c.use, c.adapter.breakers[c.use.class]
	// A probe does not wait in line: it is the one call a half-open breaker lets pass, and only its
	// result moves the breaker.
	probe := !use.ungated && breaker.State() == guard.BreakerTrial
	if a.turns != nil && !use.unpooled && !probe {
		turn, waited, err := a.takeTurn(c.Context, use)
		if err != nil {
			c.err = err
			return errNoNews
		}
		defer func() { <-turn }()
		if waited && !use.ungated && breaker.State() == guard.BreakerOpen {
			// Redis went away while the call was in line.
			c.err = reject(c.Context, use)
			return errNoNews
		}
	}

	var base context.Context = c
	if probe {
		// A caller that goes away must not take the probe with it.
		base = context.WithoutCancel(c)
	}
	callCtx, cancel := context.WithTimeout(base, a.timeouts[use.class])
	defer cancel()

	c.sent = true
	c.err = c.send(callCtx)
	return c.verdict(probe)
}

// verdict is what the result of a call that was sent says about Redis.
func (c *call) verdict(probe bool) error {
	switch {
	case answered(c.err):
		return nil
	case !probe && c.Err() != nil:
		// The caller gave up; that says nothing about Redis.
		return errNoNews
	default:
		recordUnavailable(c.Context, c.use, reasonFailed)
		return errNoAnswer
	}
}

func reject(ctx context.Context, use Use) error {
	recordUnavailable(ctx, use, reasonRejected)
	return fmt.Errorf("%s: %w", use.name, ErrUnavailable)
}

// takeTurn waits until a connection of the pool is free. Taking one value from turn frees it, and
// waited is true if there was a line. The breaker never learns of the wait: a line in this process is
// no sign that Redis is away. When it is, the calls that hold the connections fail and say so.
func (a *Adapter) takeTurn(ctx context.Context, use Use) (turn <-chan struct{}, waited bool, err error) {
	var kept chan struct{}
	if use.kept {
		kept = a.kept
	}
	select {
	case a.turns <- struct{}{}:
		return a.turns, false, nil
	case kept <- struct{}{}:
		return a.kept, false, nil
	default:
	}
	timer := time.NewTimer(a.timeouts[use.class])
	defer timer.Stop()
	select {
	case a.turns <- struct{}{}:
		return a.turns, true, nil
	case kept <- struct{}{}:
		return a.kept, true, nil
	case <-ctx.Done():
		return nil, true, fmt.Errorf("%s: waiting for a redis connection: %w", use.name, ctx.Err())
	case <-timer.C:
		recordUnavailable(ctx, use, reasonBusy)
		return nil, true, fmt.Errorf("%s: %w", use.name, ErrBusy)
	}
}

// answered reports whether Redis replied, with a value or with an error.
func answered(err error) bool {
	if err == nil {
		return true
	}
	_, replied := errors.AsType[redis.Error](err)
	return replied
}

func stateName(s guard.BreakerState) string {
	switch s {
	case guard.BreakerOpen:
		return StateOpen
	case guard.BreakerTrial:
		return StateHalfOpen
	case guard.BreakerClosed:
		return StateClosed
	}
	return StateClosed
}
