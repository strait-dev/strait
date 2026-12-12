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

	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/redis/go-redis/v9"
)

// ErrUnavailable is the error of a command the breaker did not send to Redis.
var ErrUnavailable = errors.New("redis unavailable: circuit breaker open")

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
}

// Adapter is the redis.Hook that applies deadlines and breakers. The
// deadline classes have their own breakers, so a Redis that is only slow does
// not take the slower calls down with the cheap ones.
type Adapter struct {
	timeouts [classCount]time.Duration
	breakers [classCount]circuitbreaker.CircuitBreaker[any]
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
	for c := range classCount {
		a.breakers[c] = newBreaker(c, cfg)
	}
	return a
}

func newBreaker(c class, cfg Config) circuitbreaker.CircuitBreaker[any] {
	return circuitbreaker.NewBuilder[any]().
		WithFailureThreshold(uint(cfg.Failures)).
		WithDelay(cfg.Cooldown).
		WithSuccessThreshold(1).
		OnStateChanged(func(e circuitbreaker.StateChangedEvent) {
			state := stateName(e.NewState)
			recordBreakerState(c, state)
			switch e.NewState {
			case circuitbreaker.OpenState:
				slog.Warn("redis circuit breaker opened", "class", c.String())
			case circuitbreaker.ClosedState:
				slog.Info("redis circuit breaker closed", "class", c.String())
			case circuitbreaker.HalfOpenState:
			}
		}).
		Build()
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
		err := a.call(ctx, func(ctx context.Context) error { return next(ctx, cmd) })
		if errors.Is(err, ErrUnavailable) {
			cmd.SetErr(err)
		}
		return err
	}
}

// ProcessPipelineHook implements redis.Hook.
func (a *Adapter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := a.call(ctx, func(ctx context.Context) error { return next(ctx, cmds) })
		if errors.Is(err, ErrUnavailable) {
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

func (a *Adapter) call(ctx context.Context, send func(context.Context) error) error {
	if ctx.Value(insideKey{}) != nil {
		return send(ctx)
	}
	use := useFrom(ctx)
	breaker := a.breakers[use.class]
	probe := false
	if !use.ungated {
		if !breaker.TryAcquirePermit() {
			recordUnavailable(ctx, use, reasonRejected)
			return fmt.Errorf("%s: %w", use.name, ErrUnavailable)
		}
		probe = breaker.IsHalfOpen()
	}

	base := context.WithValue(ctx, insideKey{}, true)
	if probe {
		// The probe's result is the only thing that moves a half-open
		// breaker, so a caller that goes away must not take it with it.
		base = context.WithoutCancel(base)
	}
	callCtx, cancel := context.WithTimeout(base, a.timeouts[use.class])
	defer cancel()

	err := send(callCtx)

	switch {
	case answered(err):
		if !use.ungated {
			breaker.RecordSuccess()
		}
	case !probe && ctx.Err() != nil:
		// The caller gave up; that says nothing about Redis.
	default:
		if !use.ungated {
			breaker.RecordFailure()
		}
		recordUnavailable(ctx, use, reasonFailed)
	}
	return err
}

// answered reports whether Redis replied, with a value or with an error.
func answered(err error) bool {
	if err == nil {
		return true
	}
	_, replied := errors.AsType[redis.Error](err)
	return replied
}

func stateName(s circuitbreaker.State) string {
	switch s {
	case circuitbreaker.OpenState:
		return StateOpen
	case circuitbreaker.HalfOpenState:
		return StateHalfOpen
	case circuitbreaker.ClosedState:
		return StateClosed
	}
	return StateClosed
}
