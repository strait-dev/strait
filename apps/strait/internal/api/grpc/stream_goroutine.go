package grpc

import (
	"log/slog"
	"runtime/debug"

	"github.com/sourcegraph/conc"
	"google.golang.org/grpc/codes"
)

// errWorkerStreamPanicked closes a stream one of whose goroutines panicked. The
// panic value stays in the log.
var errWorkerStreamPanicked = &streamCloseError{
	code:   codes.Internal,
	reason: "panic",
	msg:    "internal server error",
}

// goStreamLoop runs one goroutine of a worker stream and reports a panic in it
// as the end of the stream. A WaitGroup re-raises a panic only when it is
// waited, and a stream that lost a goroutine unnoticed stays half served.
func goStreamLoop(wg *conc.WaitGroup, loop string, onPanic func(error), fn func()) {
	wg.Go(func() {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("grpc worker stream goroutine panicked, closing stream",
					"goroutine", loop,
					"panic", r,
					"stack", string(debug.Stack()),
				)
				onPanic(errWorkerStreamPanicked)
			}
		}()
		fn()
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
