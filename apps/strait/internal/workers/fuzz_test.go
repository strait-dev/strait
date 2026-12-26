package workers

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// FuzzWorkerRegistration_PROTO007_WRK033 feeds random WorkerRegistration-like inputs through the
// in-memory registry validation path. It must never panic; only valid or error returns.
func FuzzWorkerRegistration_PROTO007_WRK033(f *testing.F) {
	// Seed corpus: edge cases the fuzzer should start from.
	f.Add("", "", int32(0), int32(0))
	f.Add("worker-1", "proj-a", int32(4), int32(4))
	f.Add(strings.Repeat("x", maxWorkerIDLen), "proj", int32(1), int32(1))
	f.Add(strings.Repeat("x", maxWorkerIDLen+1), "proj", int32(1), int32(1))
	f.Add("worker\x00null", "proj", int32(1), int32(1))
	f.Add("worker\nfeed", "proj\ttab", int32(100), int32(50))
	f.Add(strings.Repeat("unicode-", 20), "proj", int32(0), int32(0))

	f.Fuzz(func(_ *testing.T, workerID, projectID string, slotsTotal, slotsAvailable int32) {
		// validateRegistration must never panic, regardless of input. If it
		// rejects, we stop: no in-memory registry mutation should follow.
		regProto := &workerv1.WorkerRegistration{
			WorkerId:       workerID,
			SlotsTotal:     slotsTotal,
			SlotsAvailable: slotsAvailable,
		}
		if err := validateRegistration(regProto); err != nil {
			return
		}

		r := NewConnectionRegistry()
		ch := make(chan *workerv1.ServerMessage, 1)
		w := &ConnectedWorker{
			WorkerID:       workerID,
			ProjectID:      projectID,
			APIKeyID:       "fuzz-key",
			Queues:         []string{"default"},
			SlotsTotal:     slotsTotal,
			SlotsAvailable: slotsAvailable,
			Status:         "active",
			SendCh:         ch,
			revokeCh:       make(chan struct{}),
		}

		// Must not panic.
		_ = r.Register(w)
		r.Deregister(workerID, w.regToken)
	})
}

// FuzzQueueName feeds random queue names through the worker pick.
// The registry must never panic regardless of queue name content.
func FuzzQueueName(f *testing.F) {
	// Seed corpus.
	f.Add("default")
	f.Add("")
	f.Add("q\x00null")
	f.Add(strings.Repeat("q", 1000))
	f.Add("queue with spaces")
	f.Add("queue\nnewline")
	f.Add("q/slash")
	f.Add("q:colon")

	f.Fuzz(func(_ *testing.T, queueName string) {
		r := NewConnectionRegistry()
		ch := make(chan *workerv1.ServerMessage, 1)
		w := &ConnectedWorker{
			WorkerID:       "fuzz-worker",
			ProjectID:      "proj-a",
			APIKeyID:       "key-1",
			Queues:         []string{queueName},
			SlotsTotal:     4,
			SlotsAvailable: 4,
			Status:         "active",
			SendCh:         ch,
			revokeCh:       make(chan struct{}),
		}
		_ = r.Register(w)

		// Must not panic.
		_, _ = pickWorker(r, "proj-a", queueName)
		queues := r.SnapshotWorkerQueueAvailability().Queues
		_ = queues
	})
}

// FuzzRunID reads any text a worker may send as a run id: the forms of one run are one id, and any
// other text stays what it is.
func FuzzRunID(f *testing.F) {
	f.Add("0197a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
	f.Add("")
	f.Add("run_")
	f.Add("run_\x00")
	f.Add(strings.Repeat("r", 4096))

	f.Fuzz(func(t *testing.T, text string) {
		id := internalRunID(text)
		assert.Equal(t, id, internalRunID(id))
		if id != text {
			assert.Equal(t, text, publicRunID(id))
		}
	})
}

// FuzzTaskResult verifies that any status, error and output a worker sends makes a
// result the executor can route: a failure keeps its text, and a success never carries
// an output that is not JSON.
func FuzzTaskResult(f *testing.F) {
	f.Add("", "", []byte(nil))
	f.Add("success", "", []byte(`{"ok":true}`))
	f.Add("success", "", []byte(`{"ok":`))
	f.Add("failed", "boom", []byte("not json"))
	f.Add("\x00\x01", "\x00", []byte{0})
	f.Add(strings.Repeat("s", 10000), strings.Repeat("e", 10000), []byte(nil))
	f.Add("status with\nnewline", "err\twith\ttab", []byte(`1`))

	f.Fuzz(func(t *testing.T, status, errMsg string, output []byte) {
		got := answerFrom(&workerv1.TaskResult{AssignmentId: "task-1", Status: status, ErrorMessage: errMsg, OutputJson: output}).result()

		assert.Equal(t, "task-1", got.AssignmentID)
		if got.Succeeded() {
			assert.Equal(t, "success", status)
			assert.True(t, len(got.Output) == 0 || json.Valid(got.Output))
			return
		}
		assert.NotEmpty(t, got.FailureMessage())
		if status != "success" {
			assert.Equal(t, truncateWithMarker(errMsg, maxErrorMsgBytes), got.Error)
		}
	})
}
