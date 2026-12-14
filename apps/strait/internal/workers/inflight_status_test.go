package workers

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// A call that still runs is a normal report. Any other word that says no outcome means the same, and is
// worth a warning because the worker may have meant something else.
//
//nolint:paralleltest // replaces the default logger.
func TestReportOfARunningCall_PROTO055(t *testing.T) {
	logs := &bytes.Buffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for status, warns := range map[string]bool{"running": false, "zombie": true, "": true} {
		logs.Reset()
		report := &workerv1.InFlightTask{RunId: "r", AssignmentId: "a", Attempt: 1, Status: status}
		// No store is behind the service, so a report that touched the database would panic.
		require.NoError(t, (&workerService{}).reconcileInFlightTasks(t.Context(), "w", "p", []*workerv1.InFlightTask{report}))
		assert.Equal(t, warns, bytes.Contains(logs.Bytes(), []byte("unknown in-flight task status")), "status %q: %s", status, logs)
		assert.True(t, stillRuns(report), "status %q", status)
	}
}
