package workers

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestTaskAnswer(t *testing.T) {
	t.Parallel()

	t.Run("WRK-185 PROTO-016 a result is typed and names the assignment it closes", func(t *testing.T) {
		t.Parallel()
		got := answerFrom(&workerv1.TaskResult{
			RunId: "r1", AssignmentId: "task-1", Status: "success", ErrorMessage: "ignored", OutputJson: []byte(`{"ok":true}`),
		}).result()

		assert.Equal(t, workertask.Result{
			AssignmentID: "task-1", Status: workertask.StatusSuccess, Error: "ignored", Output: json.RawMessage(`{"ok":true}`),
		}, got)
	})

	t.Run("a failure keeps the worker's message", func(t *testing.T) {
		t.Parallel()
		got := answerFrom(&workerv1.TaskResult{AssignmentId: "task-1", Status: "failed", ErrorMessage: "something went wrong"}).result()

		assert.Equal(t, workertask.Result{AssignmentID: "task-1", Status: workertask.StatusFailed, Error: "something went wrong"}, got)
	})

	t.Run("PROTO-037 the output is a copy", func(t *testing.T) {
		t.Parallel()
		message := &workerv1.TaskResult{Status: "success", OutputJson: []byte(`{"ok":true}`)}
		got := answerFrom(message)

		message.OutputJson[6] = 'f'
		assert.JSONEq(t, `{"ok":true}`, string(got.output))
	})

	t.Run("a success with an output that is not JSON is a failure, and a failure with one is not looked at", func(t *testing.T) {
		t.Parallel()
		got := answerFrom(&workerv1.TaskResult{Status: "success", OutputJson: []byte(`{"ok":`)}).result()
		assert.Equal(t, workertask.Result{Status: workertask.StatusFailed, Error: invalidWorkerOutputError}, got)

		got = answerFrom(&workerv1.TaskResult{Status: "failed", ErrorMessage: "boom", OutputJson: []byte(`{"ok":`)}).result()
		assert.Equal(t, "boom", got.Error)
	})

	t.Run("PROTO-020 judging a result leaves the message of the worker as it came", func(t *testing.T) {
		t.Parallel()
		for name, message := range map[string]*workerv1.TaskResult{
			"a declared error": {Status: "failed", ErrorMessage: "trace", DeclaredError: &workerv1.DeclaredError{Type: "x", Message: "y"}},
			"a bad reference":  {Status: "success", OutputRef: &workerv1.ValueRef{Uri: "s3://b/k"}},
			"a bad output":     {Status: "success", OutputJson: []byte(`{`)},
			"a server status":  {Status: "declared"},
			"a workflow call":  {Status: "success", OutputJson: []byte(`1`), WorkflowOutcome: &workerv1.WorkflowOutcome{Outcome: "completed"}},
		} {
			sent := proto.Clone(message)
			judgeReport("w", reportOfResult(message))
			assert.True(t, proto.Equal(sent, message), name)
		}
	})
}

// The two messages that report an outcome name a success differently. Each word is read by its own message only.
func TestStatusWordsOfTheProtocol(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-020 a result", func(t *testing.T) {
		t.Parallel()
		for word, want := range map[string]workertask.Status{
			"": workertask.StatusNone, "success": workertask.StatusSuccess, "failed": workertask.StatusFailed,
			"abandoned": workertask.StatusAbandoned, "refused": workertask.StatusRefused,
			"declared": workertask.StatusFailed, "reference": workertask.StatusFailed,
		} {
			got, known := resultStatus(word)
			assert.True(t, known, word)
			assert.Equal(t, want, got, word)
		}
		for _, word := range []string{"completed", "running", "Success", "made-up"} {
			_, known := resultStatus(word)
			assert.False(t, known, word)
		}
	})

	t.Run("PROTO-020 an in-flight task", func(t *testing.T) {
		t.Parallel()
		for word, want := range map[string]workertask.Status{
			"completed": workertask.StatusSuccess, "failed": workertask.StatusFailed,
			"abandoned": workertask.StatusAbandoned, "refused": workertask.StatusRefused,
		} {
			report, ended := reportOfInFlight(&workerv1.InFlightTask{Status: word})
			require.True(t, ended, word)
			assert.Equal(t, want, report.status, word)
		}
		for _, word := range []string{"", "running", "success", "declared", "reference", "made-up"} {
			_, ended := reportOfInFlight(&workerv1.InFlightTask{Status: word})
			assert.False(t, ended, word)
		}
	})
}
