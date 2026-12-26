//go:build integration

package workers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// The protocol answers a message that breaks a rule and leaves the stream open. Without the answer the
// worker believes its result was taken, and the run waits out its timeout.
func TestInvalidResultIsAnswered(t *testing.T) {
	for name, start := range planes {
		for field, spoil := range map[string]func(*workerv1.TaskResult){
			"task_result.status":      func(tr *workerv1.TaskResult) { tr.Status = "done" },
			"task_result.duration_ms": func(tr *workerv1.TaskResult) { tr.DurationMs = -1 },
		} {
			t.Run("WRK-295 "+field+", "+name, func(t *testing.T) {
				p := start(t)
				p.dispatch(func(a *workerv1.TaskAssignment) {
					bad := result(a, []byte(`1`))
					spoil(bad)
					p.worker.sendResult(bad)
					assert.Eventually(t, func() bool { return len(p.worker.refusals()) > 0 }, 5*time.Second, 5*time.Millisecond,
						"the worker is told nothing about its result")
					// The stream is still open, and a valid result ends a run the bad one left alone.
					p.worker.sendResult(result(a, []byte(`1`)))
				})
				require.NotEmpty(t, p.worker.refusals())
				refusal := p.worker.refusals()[0]
				assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, refusal.GetCode())
				assert.Equal(t, field, refusal.GetField())
			})
		}
	}
}
