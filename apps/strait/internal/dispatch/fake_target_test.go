package dispatch

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testOptions() Options {
	return Options{Key: "ik_run_1", RunID: "run-1", JobID: "job-1", Attempt: 1}
}

func TestFakeTarget(t *testing.T) {
	t.Parallel()

	t.Run("DISP-010 scripted answers are returned in order and the last one repeats", func(t *testing.T) {
		t.Parallel()
		fake := NewFakeTarget(
			FakeAnswer{Err: ErrTargetUnreachable},
			FakeAnswer{Result: Result{Output: json.RawMessage(`{"n":2}`), StatusCode: 200}},
		)

		_, err := Call(context.Background(), fake, nil, testOptions())
		require.ErrorIs(t, err, ErrTargetUnreachable)

		for range 2 {
			result, err := Call(context.Background(), fake, nil, testOptions())
			require.NoError(t, err)
			assert.JSONEq(t, `{"n":2}`, string(result.Output))
			assert.Equal(t, 200, result.StatusCode)
		}
	})

	t.Run("DISP-010 a fake with no script succeeds with an empty result", func(t *testing.T) {
		t.Parallel()
		result, err := Call(context.Background(), NewFakeTarget(), []byte(`{}`), testOptions())
		require.NoError(t, err)
		assert.Empty(t, result.Output)
	})

	t.Run("DISP-011 every call is recorded in order with payload, key, deadline and trace id", func(t *testing.T) {
		t.Parallel()
		fake := NewFakeTarget()
		deadline := time.Now().Add(time.Hour)
		payload := []byte(`{"order":1}`)
		opts := testOptions()
		opts.Metadata = map[string]string{domain.RunMetadataTraceParent: "00-trace-span-01"}
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()

		_, err := Call(ctx, fake, payload, opts)
		require.NoError(t, err)
		payload[0] = 'X'
		opts.Attempt = 2
		_, err = Call(ctx, fake, []byte(`{"order":2}`), opts)
		require.NoError(t, err)

		calls := fake.Calls()
		require.Len(t, calls, 2)
		assert.JSONEq(t, `{"order":1}`, string(calls[0].Payload), "the record is a copy of what was sent")
		assert.JSONEq(t, `{"order":2}`, string(calls[1].Payload))
		assert.Equal(t, "ik_run_1", calls[0].Key)
		assert.Equal(t, "00-trace-span-01", calls[0].TraceParent)
		assert.True(t, deadline.Equal(calls[0].Deadline), "deadline = %v, want %v", calls[0].Deadline, deadline)
		assert.Equal(t, []int{1, 2}, []int{calls[0].Attempt, calls[1].Attempt})
	})
}

func TestFakeTargetFailureKinds(t *testing.T) {
	t.Parallel()

	t.Run("DISP-116 a target that never answers times out", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		result, err := Call(ctx, NewFakeTarget(FakeAnswer{Block: true}), nil, testOptions())

		require.ErrorIs(t, err, ErrCallTimedOut)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.True(t, result.AttemptExpired)
	})

	t.Run("DISP-116 unreachable, blocked and no worker keep their type", func(t *testing.T) {
		t.Parallel()
		for _, scripted := range []error{ErrTargetUnreachable, ErrTargetBlocked, ErrNoWorkerAvailable} {
			result, err := Call(context.Background(), NewFakeTarget(FakeAnswer{Err: scripted}), nil, testOptions())
			require.ErrorIs(t, err, scripted)
			assert.False(t, result.AttemptExpired)
		}
	})

	t.Run("DISP-116 a rejection carries its status", func(t *testing.T) {
		t.Parallel()
		fake := NewFakeTarget(FakeAnswer{Err: &TargetRejectedError{Status: 422}})

		_, err := Call(context.Background(), fake, nil, testOptions())

		var rejected *TargetRejectedError
		require.ErrorAs(t, err, &rejected)
		assert.Equal(t, 422, rejected.Status)
		var endpointErr *domain.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		assert.Equal(t, 422, endpointErr.StatusCode)
	})

	t.Run("DISP-116 an output the result schema rejects is a bad result and is not returned", func(t *testing.T) {
		t.Parallel()
		fake := NewFakeTarget(FakeAnswer{Result: Result{Output: json.RawMessage(`{"total":"many"}`)}})
		opts := testOptions()
		opts.ResultSchema = json.RawMessage(`{"type":"object","properties":{"total":{"type":"integer"}}}`)

		result, err := Call(context.Background(), fake, nil, opts)

		require.ErrorIs(t, err, ErrBadResult)
		assert.Empty(t, result.Output)
	})
}

func TestCallBounds(t *testing.T) {
	t.Parallel()

	t.Run("DISP-165 a call has the caller's bound and none of its own", func(t *testing.T) {
		t.Parallel()
		fake := NewFakeTarget()
		deadline := time.Now().Add(time.Hour)
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()

		_, err := Call(ctx, fake, nil, testOptions())
		require.NoError(t, err)
		_, err = Fallback(context.Background(), fake, nil, testOptions(), ErrTargetUnreachable)
		require.NoError(t, err)

		calls := fake.Calls()
		require.Len(t, calls, 2)
		assert.True(t, deadline.Equal(calls[0].Deadline), "deadline = %v, want %v", calls[0].Deadline, deadline)
		assert.Zero(t, calls[1].Deadline, "no bound without one on ctx")
	})
}
