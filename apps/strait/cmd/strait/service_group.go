package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/leonardomso/tick"
	"github.com/samber/lo"

	"strait/internal/telemetry"
)

// serviceGroup runs the services of one process. The signal, the first failure and the first panic
// end the context of all of them. Make it with runServices.
type serviceGroup struct {
	// run starts a service on the context of the services.
	run func(name string, service func(context.Context) error)
	// outliving returns the context of the process without its end, for what runs until every
	// service has stopped.
	outliving func() context.Context
}

// Go starts a service. It starts also when the process is already told to stop: a service is often
// half of a pair, such as a listener and the wait that shuts it down, and one half without the other
// would hang the stop or lose its drain.
func (g *serviceGroup) Go(name string, service func(context.Context) error) { g.run(name, service) }

// runServices calls start, which starts the services, and waits until every one has ended. It
// returns the error of start and of each service that failed. An error that only says that the
// context of the services ended is no failure.
func runServices(signal context.Context, start func(*serviceGroup) error) error {
	ctx, cancel := context.WithCancel(signal)
	defer cancel()
	// tick starts no task once its group is canceled. So the signal does not cancel the group, and a
	// failure reaches it only once start has returned and everything it started runs.
	var starting sync.WaitGroup
	started := make(chan struct{})
	_, err := tick.RunJoin(context.WithoutCancel(signal), tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
		ready := false
		defer func() {
			if !ready {
				cancel() // what already runs drains as it does at a shutdown
			}
			starting.Wait()
			close(started)
		}()
		err := start(&serviceGroup{
			run: func(name string, service func(context.Context) error) {
				starting.Add(1)
				g.Go(name, func(context.Context) (tick.None, error) { //nolint:contextcheck // a service gets the context that the signal ends
					starting.Done()
					ended := false
					defer func() {
						if !ended {
							cancel()
							<-started
						}
					}()
					err := runService(ctx, name, service)
					ended = err == nil
					return tick.None{}, err
				})
			},
			outliving: func() context.Context { return context.WithoutCancel(signal) },
		})
		ready = err == nil
		return tick.None{}, err
	})
	return err
}

// runService runs one service and returns why it failed, or nil. The error has the name of the
// service, so that two services with the same error stay two failures.
func runService(ctx context.Context, name string, service func(context.Context) error) error {
	_, err := tick.Try(ctx, name, func(ctx context.Context) (tick.None, error) {
		return tick.None{}, service(ctx)
	})
	if err == nil || ctx.Err() != nil && onlyCanceled(err) {
		return nil
	}
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		// Now, and not when the process ends: the drain of the other services can take a minute.
		slog.ErrorContext(ctx, "service panicked; the process stops", "service", name, "panic", p.Value, "stack", string(p.Stack))
	}
	return fmt.Errorf("%s: %w", name, err)
}

// onlyCanceled reports whether err says nothing but that a context was canceled. One that also wraps
// another error does not.
func onlyCanceled(err error) bool {
	switch e := err.(type) { //nolint:errorlint // it walks the tree itself
	case interface{ Unwrap() []error }:
		return lo.EveryBy(e.Unwrap(), onlyCanceled)
	case interface{ Unwrap() error }:
		return onlyCanceled(e.Unwrap())
	default:
		return errors.Is(err, context.Canceled)
	}
}

// loopGroup holds tasks that outlive the services, because the drain of a service still needs them. They
// do not depend on each other: a panic ends the loop it is in and no other one.
type loopGroup struct{ scope *tick.Scope }

// newLoopGroup returns a group on the values of ctx. Its loops end with stop, not with ctx.
func newLoopGroup(ctx context.Context) *loopGroup {
	return &loopGroup{scope: tick.Open(context.WithoutCancel(ctx), tick.NoLimit)}
}

// Go starts a loop. It gets a context that stop ends.
func (l *loopGroup) Go(name string, loop func(context.Context)) {
	l.scope.Go(name, func(ctx context.Context) (tick.None, error) {
		telemetry.RunRecovered(name, func() { loop(ctx) })
		return tick.None{}, nil
	})
}

// stop ends the loops and waits for them. It is safe to call more than once.
func (l *loopGroup) stop() {
	l.scope.Cancel()
	if err := l.scope.Close(context.Background()); err != nil {
		slog.Error("background loops did not stop cleanly", "error", err)
	}
}
