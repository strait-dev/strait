package workers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestEndedStatus(t *testing.T) {
	t.Parallel()
	const nonRetryable = workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE

	t.Run("PROTO-018 only a failed call ends for good by its reason", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, workertask.StatusRefused, endedStatus(wordFailed, nonRetryable))
		for _, reason := range []workerv1.FailureReason{
			workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED, workerv1.FailureReason_FAILURE_REASON_JOB_ERROR, 3, -1,
		} {
			assert.Equal(t, wordFailed, endedStatus(wordFailed, reason), reason)
		}
		for _, status := range []string{workertask.StatusSuccess, "completed", workertask.StatusAbandoned, ""} {
			assert.Equal(t, status, endedStatus(status, nonRetryable), status)
		}
	})

	t.Run("PROTO-018 a call the worker reports when it connects keeps its reason, also with a text that cannot be stored", func(t *testing.T) {
		t.Parallel()
		report := &workerv1.InFlightTask{RunId: "r", AssignmentId: "a", Attempt: 1, Status: wordFailed, ErrorMessage: "bad\x00text", FailureReason: nonRetryable}
		report.Status = endedStatus(report.GetStatus(), report.GetFailureReason())
		failUnstorableTask(report)
		got, known := inFlightTaskResult(report)
		require.True(t, known)
		assert.Equal(t, workertask.StatusRefused, got.GetStatus())
		assert.Equal(t, unstorableWorkerResultError, got.GetErrorMessage())
	})
}
