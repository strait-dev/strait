package workers

import (
	"context"
	"errors"
	"log/slog"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc/codes"

	"strait/internal/telemetry"
)

// errWorkerStreamPanicked closes a stream one of whose goroutines panicked. The
// panic value stays in the log.
var errWorkerStreamPanicked = &streamCloseError{
	code:   codes.Internal,
	reason: "panic",
	msg:    "internal server error",
}

// The names of the goroutines of a stream in logs. They are constants, because an open stream keeps them.
const (
	loopRegistration    = "grpc worker stream registration receive"
	loopSend            = "grpc worker stream send"
	loopReceive         = "grpc worker stream receive"
	loopResult          = "grpc worker stream result"
	loopForceDisconnect = "grpc worker stream force disconnect listener"
	loopKeyRevocation   = "grpc worker stream api key revocation listener"
	loopKeyExpiry       = "grpc worker stream api key expiry listener"
)

// loopGroup starts the goroutines of a worker stream.
type loopGroup interface {
	Go(f func())
}

// streamLoops owns the goroutines of one worker stream. They never fail: goStreamLoop turns a panic into
// the end of the stream. So no goroutine of a stream can stop another one, or one of another stream.
type streamLoops struct{ scope *tick.Scope }

// newStreamLoops opens the owner. The scope must not end with the stream: the receive loop still reads
// answers after that, and tick starts nothing in a scope that has ended. Each loop has the context of the
// stream from its caller.
func newStreamLoops(ctx context.Context) streamLoops {
	return streamLoops{scope: tick.Open(context.WithoutCancel(ctx), tick.NoLimit)}
}

func (l streamLoops) Go(f func()) { l.start(f) }

func (l streamLoops) start(f func()) *tick.Task[tick.None] {
	return l.scope.Go("grpc worker stream", func(context.Context) (tick.None, error) {
		f()
		return tick.None{}, nil
	})
}

// release gives up the goroutines at the return of the handler, and may be called again. One that blocks
// on the transport ends only after that return, so nothing can wait for it here. Call it once no
// goroutine starts another one.
func (l streamLoops) release(ctx context.Context) {
	now, cancel := context.WithCancel(ctx)
	cancel()
	err := l.scope.Drain(now)
	if _, left := errors.AsType[*tick.UnfinishedError](err); err != nil && !left {
		slog.Error("grpc worker stream: a goroutine failed", fieldError, err)
	}
}

// streamListeners are the goroutines of a stream that end with its listen context, so the handler can
// wait for them.
type streamListeners struct {
	loops   streamLoops
	started []*tick.Task[tick.None]
}

func (l *streamListeners) Go(f func()) { l.started = append(l.started, l.loops.start(f)) }

func (l *streamListeners) wait() {
	for _, listener := range l.started {
		if _, err := listener.Wait(); err != nil {
			slog.Error("grpc worker stream: a listener failed", fieldError, err)
		}
	}
}

// goStreamLoop runs one goroutine of a worker stream and reports a panic in it
// as the end of the stream: one that lost a goroutine unnoticed stays half
// served.
func goStreamLoop(loops loopGroup, name string, onPanic func(error), fn func()) {
	loops.Go(func() {
		if telemetry.RunRecovered(name, fn) {
			onPanic(errWorkerStreamPanicked)
		}
	})
}

// reportStreamEnd never blocks: when streamErr is full the stream is already
// ending.
func reportStreamEnd(streamErr chan<- error) func(error) {
	return func(err error) {
		select {
		case streamErr <- err:
		default:
		}
	}
}
