//go:build integration

package store_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// The integration tests of workflow waits record what they see the store do and check it against
// specs/workflowwait with everystate conform (rule 3 of the TLA+ gate of P5). A test names the shape of its
// workflow, the waits in the order the code opens them, and the configuration is the one of the model with that
// shape in place of its own.

const workflowWaitSpecs = "../../specs/workflowwait"

// waitShape is the shape of a workflow for the model: for each wait its kind, its time to the due time in the
// model's ticks (or Never), and the waits whose results the code needs before it opens it, as TLA+ sets. raced is
// the TLA+ set of the waits inside a branch of a race that another branch may win, empty for none.
type waitShape struct {
	kind, dur, after []string
	raced            string
}

// recorder starts a recording of a run of the shape: queued, not created, no events, no waits.
func (s waitShape) recorder() *wftrace.Recorder {
	waits := make(map[string]any, len(s.kind))
	got := make(map[string]any, len(s.kind))
	for i := range s.kind {
		key := strconv.Itoa(i + 1)
		waits[key], got[key] = "none", 0
	}
	return wftrace.New(wftrace.Vars{}, wftrace.Run("queued"), wftrace.Set("created", false),
		wftrace.Set("log", []any{}), wftrace.Set("wait", waits), wftrace.Set("got", got))
}

// conform checks the recording against the model with the shape. The model splits the opening of a wait into
// three steps and one save may open several waits, so a line may follow up to six steps it does not name.
func (s waitShape) conform(t *testing.T, rec *wftrace.Recorder) {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"WorkflowWait.tla", "RunFSM.tla"} {
		body, err := os.ReadFile(filepath.Join(workflowWaitSpecs, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), body, 0o600))
	}
	quoted := make([]string, len(s.kind))
	for i, k := range s.kind {
		quoted[i] = `"` + k + `"`
	}
	module := "---- MODULE WaitShape ----\nEXTENDS WorkflowWait\n" +
		"KindShape == <<" + strings.Join(quoted, ", ") + ">>\n" +
		"DurShape == <<" + strings.Join(s.dur, ", ") + ">>\n" +
		"AfterShape == <<" + strings.Join(s.after, ", ") + ">>\n====\n"
	spec := filepath.Join(dir, "WaitShape.tla")
	require.NoError(t, os.WriteFile(spec, []byte(module), 0o600))
	base, err := os.ReadFile(filepath.Join(workflowWaitSpecs, "WorkflowWait.cfg"))
	require.NoError(t, err)
	raced := s.raced
	if raced == "" {
		raced = "{}"
	}
	// The save that decides a race closes the invoke of a branch that lost and asks for the cancel of its child in
	// the same statement, as the configurations of a race have it.
	config := strings.NewReplacer("Kind <- KindEvents", "Kind <- KindShape", "Dur <- DurEvents", "Dur <- DurShape",
		"After <- AfterSeq", "After <- AfterShape", "Raced = {}", "Raced = "+raced,
		"LostCancelsChild = FALSE", "LostCancelsChild = TRUE").Replace(string(base))
	require.Contains(t, config, "Kind <- KindShape", "the configuration of specs/workflowwait changed its shape")
	require.Contains(t, config, "Raced = "+raced, "the configuration of specs/workflowwait changed its branches")
	require.Contains(t, config, "LostCancelsChild = TRUE", "the configuration of specs/workflowwait changed its lost branches")
	cfg := filepath.Join(dir, "WaitShape.cfg")
	require.NoError(t, os.WriteFile(cfg, []byte(config), 0o600))
	tracelog.Conform(t, rec.Log(), tracelog.Model{Spec: spec, Config: cfg, Hidden: 6})
}
