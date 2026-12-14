package workers

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	workerv1 "strait/internal/workers/proto/workerv1"
)

var (
	benchPayload = []byte(`{"order_id":"ord_123","total_cents":4200}`)
	benchToken   = strings.Repeat("t", 320)
	benchKey     = strings.Repeat("k", 64)
)

// plainAssignment is a call of a plain job, which is what almost every assignment is.
func plainAssignment() *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{
		RunId:          "019b1c5e-7d3a-7c21-9f00-3f1b5a0c7e11",
		JobSlug:        "send-receipt",
		Queue:          "default",
		PayloadJson:    benchPayload,
		TimeoutSecs:    300,
		RunTokenJwt:    benchToken,
		AssignmentId:   "019b1c5e-7d3a-7c21-9f00-3f1b5a0c7e12",
		Attempt:        1,
		IdempotencyKey: benchKey,
	}
}

// BenchmarkTaskAssignment measures building and encoding one assignment, so that a field a plain
// job does not use stays free.
func BenchmarkTaskAssignment(b *testing.B) {
	b.ReportAllocs()
	buf := make([]byte, 0, 4096)
	for b.Loop() {
		msg := &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: plainAssignment()}}
		out, err := proto.MarshalOptions{}.MarshalAppend(buf[:0], msg)
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(out)))
	}
}
