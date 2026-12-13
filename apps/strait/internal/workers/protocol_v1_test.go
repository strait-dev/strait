package workers

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// unhandledMessages are the cases of protocol 1.0 this gateway accepts and does not act on. The
// ticket that handles one moves it out of here and out of the ignore rule.
func unhandledMessages() map[workerMessageKind]*workerv1.WorkerMessage {
	return map[workerMessageKind]*workerv1.WorkerMessage{
		// -1 would be refused by a gateway that reads it. Here it must not matter.
		workerMessageCredits: {Payload: &workerv1.WorkerMessage_Credits{Credits: &workerv1.Credits{Total: -1}}},
		workerMessageDrain:   {Payload: &workerv1.WorkerMessage_Drain{Drain: &workerv1.DrainRequest{Reason: "deploy"}}},
		workerMessageToolCatalog: {Payload: &workerv1.WorkerMessage_ToolCatalog{ToolCatalog: &workerv1.ToolCatalog{
			Tools: []*workerv1.ToolDefinition{{Name: "not a name"}},
		}}},
	}
}

func TestProtocolV1(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-033 every case of the worker message has a kind of its own", func(t *testing.T) {
		t.Parallel()

		seen := map[workerMessageKind]bool{}
		cases := (&workerv1.WorkerMessage{}).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
		for i := range cases.Len() {
			msg := &workerv1.WorkerMessage{}
			msg.ProtoReflect().Set(cases.Get(i), msg.ProtoReflect().NewField(cases.Get(i)))
			kind := workerMessageKindOf(msg)
			assert.NotEqual(t, workerMessageUnknown, kind, "%s would be refused as an unknown message", cases.Get(i).Name())
			assert.False(t, seen[kind], "%s shares kind %s", cases.Get(i).Name(), kind)
			assert.Contains(t, workerMessageRules[workerStreamRegistered], kind)
			seen[kind] = true
		}
	})

	t.Run("PROTO-033 a message the gateway does not act on yet never closes the stream", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		require.NoError(t, registry.Register(makeWorker("w1", "proj", "key-1", []string{"q"}, 4)))
		before := registry.Snapshot()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := newUnitWorkerStream(ctx)
		streamErr := make(chan error, 2)
		var wg conc.WaitGroup
		svc := &workerService{registry: registry}
		svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, &wg, streamErr, stream, "w1", "proj")
		for range 3 * maxMalformedMessagesPerWindow {
			for _, msg := range unhandledMessages() {
				stream.recvCh <- msg
			}
		}
		// The stream still works: a heartbeat after them is handled.
		stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: &workerv1.Heartbeat{
			SlotsAvailable: 4, SentAt: timestamppb.Now(),
		}}}
		close(stream.recvCh)

		require.ErrorIs(t, requireLoopErr(t, streamErr), io.EOF, "the stream stayed open until the client closed it")
		wg.Wait()
		after := registry.Snapshot()
		require.Len(t, after, 1)
		assert.Equal(t, before[0].SlotsTotal, after[0].SlotsTotal)
		assert.Equal(t, before[0].SlotsAvailable, after[0].SlotsAvailable)
		assert.Equal(t, before[0].Status, after[0].Status)
	})

	t.Run("WRK-062 a flood of ignored messages is paced like any other", func(t *testing.T) {
		t.Parallel()

		clock := &fakeClock{now: time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)}
		guard := newWorkerStreamGuardWithClock(nil, clock.Now)
		for kind, msg := range unhandledMessages() {
			tokens := guard.control.tokens
			handle, err := guard.admit(t.Context(), "w1", msg)
			require.NoError(t, err)
			assert.False(t, handle)
			if kind == workerMessageToolCatalog {
				assert.InDelta(t, tokens, guard.control.tokens, 1e-9, "the message limit of the stream counts it instead")
				continue
			}
			assert.InDelta(t, tokens-1, guard.control.tokens, 1e-9, "%s takes a token", kind)
		}
	})

	t.Run("PROTO-010 a result and a registration with the new fields pass the checks of today", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, validateRegistration(&workerv1.WorkerRegistration{
			WorkerId: "w1", Queues: []string{"q"}, SlotsTotal: 1, SlotsAvailable: 1, ProtocolVersion: "1.0",
			InFlightTasks: []*workerv1.InFlightTask{{RunId: "r", Status: "completed", ClaimGeneration: 2}},
		}))
		require.NoError(t, validateWorkerMessage(resultMessage(&workerv1.TaskResult{
			RunId: "r", AssignmentId: "a", Attempt: 1, Status: "failed", ClaimGeneration: 3,
			FailureReason: workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE,
		}), time.Now()))
	})
}
