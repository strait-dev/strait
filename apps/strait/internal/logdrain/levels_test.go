package logdrain

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A filter stored before the API checked level names may hold one Strait does
// not know. The worker says so once per drain, so an operator can find it.
func TestEVT188_UnknownStoredLevelIsLoggedOnce(t *testing.T) {
	t.Parallel()

	_, srv := newDrainReceiver(t, nil)
	stale := testDrain("drain-stale", "proj-1", srv.URL)
	stale.LevelFilter = []string{"Fatal", "error", "verbose"}
	valid := testDrain("drain-valid", "proj-1", srv.URL)
	valid.LevelFilter = []string{"ERROR", "warn"}
	memory := newMemoryStore(stale, valid)
	w := NewWorker(memory, newTestService(), time.Hour)
	var logs bytes.Buffer
	w.logger = slog.New(slog.NewTextHandler(&logs, nil))

	for range 2 {
		memory.feedRuns("proj-1", 1)
		drainDue(t, w)
	}

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	require.Len(t, lines, 1)
	assert.Contains(t, lines[0], "level=WARN")
	assert.Contains(t, lines[0], "drain_id=drain-stale")
	assert.Contains(t, lines[0], "project_id=proj-1")
	assert.Contains(t, lines[0], `unknown_levels="[Fatal verbose]"`)
}
