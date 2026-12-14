package workers

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// readyStream has the next message in place already, so only the checks are measured.
type readyStream struct {
	grpc.ServerStream

	ctx context.Context //nolint:containedctx // grpc.ServerStream hands out its context through a method.
}

func (s readyStream) Context() context.Context { return s.ctx }
func (readyStream) RecvMsg(any) error          { return nil }

// BenchmarkStreamMessage is what the gateway does to check one message against the limits of
// its stream, under the limits.
func BenchmarkStreamMessage(b *testing.B) {
	for name, msg := range map[string]*workerv1.WorkerMessage{
		"heartbeat": heartbeatMessage(),
		"result":    resultMessage(&workerv1.TaskResult{RunId: "run-1", AssignmentId: "a-1", Attempt: 1}),
		"log_line":  logLineMessage("run-1"),
	} {
		b.Run(name, func(b *testing.B) {
			at := time.Now()
			now := func() time.Time { at = at.Add(time.Second); return at }
			stream := newLimitedStream(readyStream{ctx: b.Context()}, now)
			guard := newWorkerStreamGuardWithClock(nil, now)
			b.ReportAllocs()
			for b.Loop() {
				if err := stream.RecvMsg(msg); err != nil {
					b.Fatal(err)
				}
				if handle, err := guard.admit(b.Context(), "w1", msg); !handle || err != nil {
					b.Fatal(handle, err)
				}
			}
		})
	}
}
