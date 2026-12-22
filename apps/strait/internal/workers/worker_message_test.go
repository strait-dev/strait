package workers

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"strait/internal/dispatch/workertask"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

func TestWorkerMessageSize(t *testing.T) {
	t.Parallel()
	line := func(size int) *workerv1.WorkerMessage {
		msg := &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{LogLine: &workerv1.LogLine{RunId: "r", Message: strings.Repeat("m", size)}}}
		msg.GetLogLine().Message = strings.Repeat("m", 2*size-proto.Size(msg))
		require.Equal(t, size, proto.Size(msg))
		return msg
	}

	t.Run("WRK-034 only a message with an output may be larger than 1 MiB, and another one does not close the stream", func(t *testing.T) {
		t.Parallel()
		guard := newWorkerStreamGuard(nil)

		handle, err := guard.admit(t.Context(), "w1", line(protocol.MaxWorkerMessageBytes))
		require.NoError(t, err)
		assert.True(t, handle)

		handle, err = guard.admit(t.Context(), "w1", line(protocol.MaxWorkerMessageBytes+1))
		require.NoError(t, err)
		assert.False(t, handle)

		handle, err = guard.admit(t.Context(), "w1", resultMessage(&workerv1.TaskResult{
			RunId: "r", AssignmentId: "a", Attempt: 1, Status: string(workertask.StatusSuccess), OutputJson: make([]byte, protocol.MaxInlineOutputBytes+1),
		}))
		require.NoError(t, err)
		assert.True(t, handle, "a result arrives, and its output is refused")
	})
}

func TestWorkerMessageTimes(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	beat := func(hb *workerv1.Heartbeat) error {
		return validateWorkerMessage(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: hb}}, now)
	}

	t.Run("PROTO-036 sent_at wins over timestamp_unix", func(t *testing.T) {
		t.Parallel()
		milliseconds := now.UnixMilli() // a unit mistake in the older field
		require.ErrorContains(t, beat(&workerv1.Heartbeat{TimestampUnix: milliseconds}), "heartbeat.timestamp_unix")
		require.NoError(t, beat(&workerv1.Heartbeat{TimestampUnix: milliseconds, SentAt: timestamppb.New(now)}))
		require.ErrorContains(t, beat(&workerv1.Heartbeat{TimestampUnix: now.Unix(), SentAt: timestamppb.New(now.Add(48 * time.Hour))}), "heartbeat.sent_at")
		require.ErrorContains(t, beat(&workerv1.Heartbeat{SentAt: &timestamppb.Timestamp{Nanos: -1}}), "heartbeat.sent_at")
	})

	t.Run("PROTO-036 logged_at wins over timestamp_unix_ms", func(t *testing.T) {
		t.Parallel()
		older := now.Add(-time.Minute).UnixMilli()
		assert.Equal(t, older, loggedAtUnixMs(&workerv1.LogLine{TimestampUnixMs: older}))
		assert.Equal(t, now.UnixMilli(), loggedAtUnixMs(&workerv1.LogLine{TimestampUnixMs: older, LoggedAt: timestamppb.New(now)}))
		assert.Equal(t, now.UnixMilli(), sanitizeWorkerLogTimestamp(loggedAtUnixMs(&workerv1.LogLine{
			LoggedAt: &timestamppb.Timestamp{Seconds: 1 << 62},
		}), now), "a time that is not plausible is replaced")
	})
}

// FuzzWorkerResultBytes_WRK226 reads any bytes a worker sends as a message. What passes the checks of the
// stream and becomes a result never holds an output that the server refuses.
func FuzzWorkerResultBytes_WRK226(f *testing.F) {
	seed := func(tr *workerv1.TaskResult) {
		raw, err := proto.Marshal(resultMessage(tr))
		require.NoError(f, err)
		f.Add(raw)
	}
	seed(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1, Status: string(workertask.StatusSuccess), OutputJson: []byte(`{"ok":true}`)})
	seed(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1, Status: string(workertask.StatusSuccess), OutputJson: []byte(`{`)})
	seed(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1, Status: string(workertask.StatusSuccess), OutputRef: &workerv1.ValueRef{Uri: "s3://b/k"}})
	seed(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: -1, Status: string(workertask.StatusRefused), ClaimGeneration: -1, DurationMs: 1 << 62})
	seed(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1, Status: wordFailed, FailureReason: workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE})
	seed(&workerv1.TaskResult{RunId: strings.Repeat("r", maxRunIDLen+1), Status: "failed", ErrorMessage: "\x00"})
	f.Add([]byte{0xff, 0xff})
	f.Add([]byte(nil))

	f.Fuzz(func(t *testing.T, raw []byte) {
		msg := &workerv1.WorkerMessage{}
		if proto.Unmarshal(raw, msg) != nil {
			return
		}
		handle, err := newWorkerStreamGuard(nil).admit(context.Background(), "w1", msg)
		require.NoError(t, err, "one message never closes the stream")
		tr := msg.GetTaskResult()
		if !handle || tr == nil {
			return
		}
		assert.NotEmpty(t, tr.GetRunId())
		assert.LessOrEqual(t, len(tr.GetAssignmentId()), maxRunIDLen)
		assert.Positive(t, tr.GetAttempt())

		sentRef, succeeded := tr.GetOutputRef() != nil, tr.GetStatus() == string(workertask.StatusSuccess)
		permanent := tr.GetStatus() == wordFailed && tr.GetFailureReason() == workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE
		answer, refusal := judgeReport("w", reportOfResult(tr))
		got := answer.result()
		assert.False(t, permanent && got.Status != workertask.StatusRefused, "a failure that a retry cannot help stays one")
		if succeeded && sentRef {
			require.NotNil(t, refusal)
			assert.Equal(t, workertask.StatusRefused, got.Status)
		}
		if !got.Succeeded() {
			assert.NotEmpty(t, got.FailureMessage())
			return
		}
		assert.False(t, sentRef)
		assert.LessOrEqual(t, len(got.Output), protocol.MaxInlineOutputBytes)
		assert.True(t, len(got.Output) == 0 || json.Valid(got.Output))
	})
}
