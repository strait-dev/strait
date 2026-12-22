//go:build integration

package workers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// failedWith is a failed result with a reason.
func failedWith(a *workerv1.TaskAssignment, reason workerv1.FailureReason, message string) *workerv1.TaskResult {
	tr := result(a, nil)
	tr.Status, tr.ErrorMessage, tr.FailureReason = wordFailed, message, reason
	return tr
}

func TestFailureReason(t *testing.T) {
	const nonRetryable = workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE
	for name, start := range planes {
		t.Run("PROTO-018 the reason of a failed result decides whether the run may be tried again, "+name, func(t *testing.T) {
			p := start(t)
			for reason, want := range map[workerv1.FailureReason]workertask.Status{
				workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED: wordFailed,
				workerv1.FailureReason_FAILURE_REASON_JOB_ERROR:   wordFailed,
				nonRetryable: workertask.StatusRefused,
				99:           wordFailed,
			} {
				got := p.dispatch(func(a *workerv1.TaskAssignment) { p.worker.sendResult(failedWith(a, reason, "card declined")) })
				assert.Equal(t, want, got.Status, "reason %d", reason)
				assert.Equal(t, "card declined", got.Error)
			}
			assert.Empty(t, p.worker.refusals(), "the worker said it, so it is not told")
		})

		t.Run("PROTO-018 a text the database does not take loses the text and not the reason, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) { p.worker.sendResult(failedWith(a, nonRetryable, "bad\x00text")) })
			assert.Equal(t, workertask.StatusRefused, got.Status)
			assert.Equal(t, unstorableWorkerResultError, got.Error)
		})

		t.Run("PROTO-018 a reason on a success changes nothing, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, []byte(`{"ok":true}`))
				tr.FailureReason = nonRetryable
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusSuccess, got.Status)
			got = p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, []byte(`{`))
				tr.FailureReason = nonRetryable
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusFailed, got.Status, "an output that is not JSON fails the attempt, whatever else the result says")
		})

		t.Run("PROTO-018 a failure the worker reports when it connects again keeps its reason, "+name, func(t *testing.T) {
			p := start(t)
			run, got := p.run(), make(chan *workertask.Result, 1)
			p.background(func(context.Context) {
				result, err := p.send(within(t), run, p.job)
				assert.NoError(t, err)
				got <- result
			})
			a := p.worker.waitFor(1)[0]
			p.gateway.connect("w1", workerOptions{slots: 2, work: neverAnswers, inFlight: []*workerv1.InFlightTask{{
				RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), ClaimGeneration: a.GetClaimGeneration(),
				Status: wordFailed, ErrorMessage: "card declined", FailureReason: nonRetryable,
			}}})
			result := <-got
			require.NotNil(t, result)
			assert.Equal(t, workertask.StatusRefused, result.Status)
			assert.Equal(t, "card declined", result.Error)
		})
	}
}
