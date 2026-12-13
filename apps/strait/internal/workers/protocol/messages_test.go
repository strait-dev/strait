package protocol

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func fieldOf(t *testing.T, err error) string {
	t.Helper()
	var field *FieldError
	require.ErrorAs(t, err, &field)
	return field.Field
}

func TestCheckCredits(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-024 a credit total is 0 to the maximum", func(t *testing.T) {
		t.Parallel()
		for _, total := range []int32{0, 1, MaxCredits} {
			require.NoError(t, CheckCredits(&workerv1.Credits{Total: total}), total)
		}
		for _, total := range []int32{-1, MaxCredits + 1, math.MinInt32, math.MaxInt32} {
			assert.Equal(t, "credits.total", fieldOf(t, CheckCredits(&workerv1.Credits{Total: total})), total)
		}
	})
}

func TestResultFailureReason(t *testing.T) {
	t.Parallel()

	result := func(status string, reason workerv1.FailureReason) *workerv1.TaskResult {
		return &workerv1.TaskResult{Status: status, FailureReason: reason}
	}

	t.Run("PROTO-018 a worker may send job_error and non_retryable", func(t *testing.T) {
		t.Parallel()
		for reason, want := range map[workerv1.FailureReason]domain.FailureReason{
			workerv1.FailureReason_FAILURE_REASON_JOB_ERROR:     domain.FailureReasonJobError,
			workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE: domain.FailureReasonNonRetryable,
			// What a worker older than version 1.0 sends.
			workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED: domain.FailureReasonJobError,
		} {
			got, err := ResultFailureReason(result(ResultFailed, reason))
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
		got, err := ResultFailureReason(result(ResultSuccess, workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED))
		require.NoError(t, err)
		assert.Equal(t, domain.FailureReasonNone, got)
	})

	t.Run("PROTO-018 a reason that only the server gives is refused", func(t *testing.T) {
		t.Parallel()
		// The enum has no value for system_error, so a worker can send only a bare number or a name
		// the JSON form refuses.
		_, err := ResultFailureReason(result(ResultFailed, 3))
		assert.Equal(t, "task_result.failure_reason", fieldOf(t, err))
		require.Error(t, protojson.Unmarshal([]byte(`{"failureReason":"FAILURE_REASON_SYSTEM_ERROR"}`), &workerv1.TaskResult{}))
		assert.Len(t, workerv1.FailureReason_name, 3, "a new reason needs a decision about who may send it")

		_, err = ResultFailureReason(result(ResultSuccess, workerv1.FailureReason_FAILURE_REASON_JOB_ERROR))
		assert.Equal(t, "task_result.failure_reason", fieldOf(t, err))
		for _, unknown := range []string{"", "SUCCESS", "abandoned"} {
			_, err = ResultFailureReason(result(unknown, workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED))
			assert.Equal(t, "task_result.status", fieldOf(t, err))
		}
	})
}

func FuzzResultFailureReason(f *testing.F) {
	for _, seed := range []*workerv1.TaskResult{
		{Status: ResultSuccess, OutputJson: []byte(`{}`)},
		{Status: ResultFailed, FailureReason: workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE, ClaimGeneration: 1},
		{Status: ResultFailed, FailureReason: -1, OutputRef: &workerv1.ValueRef{Uri: "u", SizeBytes: -1}},
	} {
		raw, err := proto.Marshal(seed)
		require.NoError(f, err)
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var result workerv1.TaskResult
		if proto.Unmarshal(raw, &result) != nil {
			return
		}
		reason, err := ResultFailureReason(&result)
		if err != nil {
			return
		}
		assert.Contains(t, []domain.FailureReason{
			domain.FailureReasonNone, domain.FailureReasonJobError, domain.FailureReasonNonRetryable,
		}, reason)
		assert.Equal(t, result.GetStatus() == ResultSuccess, reason == domain.FailureReasonNone)
	})
}

func TestSavedResults(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-015 replaying the saved results makes the same step calls in the same order", func(t *testing.T) {
		t.Parallel()
		sent := &workerv1.TaskAssignment{RunKind: workerv1.RunKind_RUN_KIND_WORKFLOW, SavedResults: []*workerv1.SavedResult{
			{StepName: "charge", StepType: "run", Status: "completed", OutputJson: []byte(`{"id":1}`)},
			{StepName: "notify", StepType: "run", Status: "failed", ErrorMessage: "mailbox full"},
			{StepName: "notify", Counter: 1, StepType: "run", Status: "completed", OutputRef: &workerv1.ValueRef{Uri: "u", SizeBytes: 300_000, Sha256: make([]byte, 32)}},
		}}
		raw, err := proto.Marshal(sent)
		require.NoError(t, err)
		var got workerv1.TaskAssignment
		require.NoError(t, proto.Unmarshal(raw, &got))
		require.True(t, proto.Equal(sent, &got))

		// The worker side: each call takes the next saved result when its identity matches.
		saved, seen := got.GetSavedResults(), map[string]int32{}
		var ran []string
		for _, step := range []string{"charge", "notify", "notify", "receipt"} {
			counter := seen[step]
			seen[step]++
			if len(saved) > 0 && saved[0].GetStepName() == step && saved[0].GetCounter() == counter {
				saved = saved[1:]
				continue
			}
			ran = append(ran, step)
		}
		assert.Empty(t, saved)
		assert.Equal(t, []string{"receipt"}, ran, "only the step with no saved result runs")
	})

	t.Run("PROTO-015 saved results together stay under the cap and the message under its own", func(t *testing.T) {
		t.Parallel()
		ofSize := func(size int) *workerv1.SavedResult {
			result := &workerv1.SavedResult{StepName: "s", OutputJson: make([]byte, size)}
			result.OutputJson = make([]byte, size-(proto.Size(result)-size))
			require.Equal(t, size, proto.Size(result))
			return result
		}
		atCap := []*workerv1.SavedResult{ofSize(MaxSavedResultsBytes / 2), ofSize(MaxSavedResultsBytes / 2)}
		require.NoError(t, CheckSavedResults(nil))
		require.NoError(t, CheckSavedResults(atCap))
		assert.Equal(t, "task_assignment.saved_results", fieldOf(t, CheckSavedResults([]*workerv1.SavedResult{atCap[0], ofSize(MaxSavedResultsBytes/2 + 1)})))

		assert.Less(t, proto.Size(&workerv1.TaskAssignment{SavedResults: atCap, PayloadJson: make([]byte, domain.InlineValueLimit)}), MaxServerMessageBytes)
	})
}

func TestTaskAssignment(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-014 the assignment carries the public run id, the attempt, the claim and the run's key", func(t *testing.T) {
		t.Parallel()
		public := "run_01h455vb4pex5vsknk084sn02q"
		id, err := domain.ParseID(domain.IDPrefixRun, public)
		require.NoError(t, err)

		var keys []string
		for attempt := int32(1); attempt <= 3; attempt++ {
			runID, err := domain.EncodeID(domain.IDPrefixRun, id)
			require.NoError(t, err)
			sent := &workerv1.TaskAssignment{
				RunId: runID, JobSlug: "send-receipt", Queue: "default", PayloadJson: []byte(`{}`), TimeoutMs: 30_000,
				RunTokenJwt: "token", HmacSignature: "v1=00", HmacTimestamp: "1", Metadata: map[string]string{"k": "v"},
				AssignmentId: "assignment", Attempt: attempt, IdempotencyKey: "key", ClaimGeneration: int64(attempt),
			}
			raw, err := proto.Marshal(sent)
			require.NoError(t, err)
			var got workerv1.TaskAssignment
			require.NoError(t, proto.Unmarshal(raw, &got))
			require.True(t, proto.Equal(sent, &got))
			assert.Equal(t, public, got.GetRunId())
			keys = append(keys, got.GetIdempotencyKey())
		}
		assert.Equal(t, []string{"key", "key", "key"}, keys)
	})

	t.Run("PROTO-014 a plain assignment spends no byte on the fields only some calls use", func(t *testing.T) {
		t.Parallel()
		raw, err := proto.Marshal(&workerv1.TaskAssignment{
			RunId: "r", JobSlug: "j", Queue: "q", PayloadJson: []byte("1"), TimeoutSecs: 5, RunTokenJwt: "t",
			AssignmentId: "a", Attempt: 1, IdempotencyKey: "k",
		})
		require.NoError(t, err)
		// What the server sent before version 1.0, byte for byte.
		want := []byte("\x0a\x01r\x12\x01j\x1a\x01q\x22\x011\x28\x05\x32\x01t\x52\x01a\x58\x01\x62\x01k")
		assert.True(t, bytes.Equal(want, raw), "%q", raw)
	})
}

func TestErrors(t *testing.T) {
	t.Parallel()

	t.Run("WRK-157 every error code is in the list once, with a category and a status a worker can act on", func(t *testing.T) {
		t.Parallel()
		categories := map[ErrorCategory]bool{}
		listed := map[int32]bool{int32(workerv1.ErrorCode_ERROR_CODE_UNSPECIFIED): true}
		for _, info := range Errors() {
			assert.False(t, listed[int32(info.Code)], info.Code)
			listed[int32(info.Code)] = true
			categories[info.Category] = true
			assert.NotEmpty(t, info.Action, info.Code)

			detail := &workerv1.ErrorDetail{Code: info.Code, Message: "why", RetryAfterMs: 5}
			st, err := Status(detail)
			require.NoError(t, err)
			// What the worker sees after the status crossed the wire.
			received := status.FromProto(st.Proto())
			assert.Equal(t, info.GRPC, received.Code(), info.Code)
			assert.Equal(t, "why", received.Message())
			require.Len(t, received.Details(), 1)
			got, ok := received.Details()[0].(*workerv1.ErrorDetail)
			require.True(t, ok)
			assert.True(t, proto.Equal(detail, got))
		}
		assert.Len(t, listed, len(workerv1.ErrorCode_name), "every code of the .proto file is listed")
		assert.Len(t, categories, 5)
	})

	t.Run("WRK-157 a code outside the list makes no status", func(t *testing.T) {
		t.Parallel()
		for _, code := range []workerv1.ErrorCode{workerv1.ErrorCode_ERROR_CODE_UNSPECIFIED, 999} {
			_, err := Status(&workerv1.ErrorDetail{Code: code})
			assert.Equal(t, "error.code", fieldOf(t, err))
		}
	})
}

// PROTO-014 and PROTO-015: whatever bytes parse as an assignment keep every field when they are
// written again, saved results in order included. The worker side of the same rule is
// FuzzWorkerMessageRoundTrip in internal/workers.
func FuzzTaskAssignmentRoundTrip(f *testing.F) {
	for _, seed := range []*workerv1.TaskAssignment{
		{},
		{RunId: "r", PayloadJson: []byte(`{}`), Attempt: 1, IdempotencyKey: "k", ClaimGeneration: 1, Metadata: map[string]string{"a": "b"}},
		{RunKind: workerv1.RunKind_RUN_KIND_WORKFLOW, SavedResults: []*workerv1.SavedResult{
			{StepName: "a"}, {StepName: "a", Counter: 1, OutputRef: &workerv1.ValueRef{Uri: "u", Sha256: make([]byte, 32)}},
		}},
	} {
		raw, err := proto.Marshal(seed)
		require.NoError(f, err)
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var first, second workerv1.TaskAssignment
		if proto.Unmarshal(raw, &first) != nil {
			return
		}
		written, err := proto.Marshal(&first)
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(written, &second))
		require.True(t, proto.Equal(&first, &second))
		// The check reads every saved result and must agree with the bytes it allows.
		if CheckSavedResults(second.GetSavedResults()) == nil {
			for _, saved := range second.GetSavedResults() {
				assert.LessOrEqual(t, proto.Size(saved), MaxSavedResultsBytes)
			}
		}
	})
}
