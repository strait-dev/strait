package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestDeclaredErrorOfAResult(t *testing.T) {
	t.Parallel()

	stored := func(tr *workerv1.TaskResult) workertask.Result {
		return workertask.Result{Status: tr.GetStatus(), Output: tr.GetOutputJson(), Error: tr.GetErrorMessage()}
	}

	t.Run("RUNS-115 a failed result keeps the error its handler declared", func(t *testing.T) {
		t.Parallel()
		tr := &workerv1.TaskResult{Status: wordFailed, ErrorMessage: "trace", DeclaredError: &workerv1.DeclaredError{
			Type: "card_declined", Message: "no funds", Retry: new(false), DataJson: []byte(`{"code":51}`),
		}}
		judgeResult("w", "task_result", tr)

		declared := stored(tr).DeclaredError()
		require.NotNil(t, declared)
		assert.False(t, declared.Retries())
		assert.Equal(t, "card_declined: no funds", tr.GetErrorMessage())
		assert.JSONEq(t, `{"code":51}`, string(declared.Data))
	})

	t.Run("RUNS-116 an error that says nothing about retries is retried after its delay", func(t *testing.T) {
		t.Parallel()
		report := &workerv1.InFlightTask{
			RunId: "r", AssignmentId: "a", Attempt: 1, Status: wordFailed,
			DeclaredError: &workerv1.DeclaredError{Type: "not_ready", RetryAfterMs: 1500},
		}
		tr, ended := inFlightTaskResult(report)
		require.True(t, ended)
		judgeResult("w", "registration.in_flight_tasks", tr)

		declared := stored(tr).DeclaredError()
		require.NotNil(t, declared)
		assert.True(t, declared.Retries())
		assert.Equal(t, 1500*time.Millisecond, declared.RetryAfter())
	})

	for name, declared := range map[string]*workerv1.DeclaredError{
		"no type":         {Message: "x", Retry: new(false)},
		"data not JSON":   {Type: "x", Retry: new(false), DataJson: []byte(`{`)},
		"a delay below 0": {Type: "x", RetryAfterMs: -1},
	} {
		t.Run("RUNS-117 an error that cannot be read declares nothing: "+name, func(t *testing.T) {
			t.Parallel()
			tr := &workerv1.TaskResult{Status: wordFailed, ErrorMessage: "boom", DeclaredError: declared}
			judgeResult("w", "task_result", tr)
			assert.Equal(t, wordFailed, tr.GetStatus())
			assert.Equal(t, "boom", tr.GetErrorMessage())
			assert.Nil(t, stored(tr).DeclaredError())
		})
	}

	t.Run("RUNS-117 a worker cannot use the stored status or declare the error of a success", func(t *testing.T) {
		t.Parallel()
		forged := &workerv1.TaskResult{Status: workertask.StatusDeclared, OutputJson: []byte(`{"type":"x","retry":false}`)}
		judgeResult("w", "task_result", forged)
		assert.Equal(t, wordFailed, forged.GetStatus())
		assert.Nil(t, stored(forged).DeclaredError())

		success := &workerv1.TaskResult{Status: workertask.StatusSuccess, OutputJson: []byte(`1`), DeclaredError: &workerv1.DeclaredError{Type: "x"}}
		judgeResult("w", "task_result", success)
		assert.Equal(t, workertask.StatusSuccess, success.GetStatus())
	})

	t.Run("RUNS-115 a declared error the database refuses still stops or keeps the retries", func(t *testing.T) {
		t.Parallel()
		for want, retry := range map[string]*bool{workertask.StatusRefused: new(false), wordFailed: nil} {
			tr := &workerv1.TaskResult{Status: wordFailed, DeclaredError: &workerv1.DeclaredError{Type: "x", Retry: retry}}
			judgeResult("w", "task_result", tr)
			failUnstorable(tr)
			assert.Equal(t, want, tr.GetStatus())
			assert.Empty(t, tr.GetOutputJson())
		}
	})
}

func TestAssignmentCarriesKeyDeadlineAndTrace(t *testing.T) {
	t.Parallel()
	now := time.Now()
	run := &domain.JobRun{ID: "r", ProjectID: "p", Attempt: 1, Metadata: map[string]string{
		domain.RunMetadataTraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "customer": "private",
	}}
	signer := assignmentSigner{jwtSigningKey: "key"}
	assign := func(ctx context.Context) *workerv1.TaskAssignment {
		a, err := signer.assignment(store.GatewayTask{
			ID: "t", RunID: "r", ProjectID: "p", Attempt: 1, Call: callOf(ctx, run, &domain.Job{TimeoutSecs: 30}, "ik", now),
		}, now)
		require.NoError(t, err)
		return a
	}

	t.Run("WRK-096 the assignment carries the key, the deadline and the trace context only", func(t *testing.T) {
		t.Parallel()
		ends := now.Add(20 * time.Second).UTC()
		a := assign(WithCall(context.Background(), "ik", ends))
		assert.Equal(t, "ik", a.GetIdempotencyKey())
		assert.True(t, ends.Equal(a.GetDeadline().AsTime()))
		assert.Equal(t, map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}, a.GetMetadata())
	})

	t.Run("WRK-096 a call without a deadline says so", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, assign(WithCall(context.Background(), "ik", time.Time{})).GetDeadline())
	})
}
