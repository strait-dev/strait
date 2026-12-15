//go:build integration && longtest

package worker

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// RunsFindingWorkflowBeat and DrainFindingWorkflowBeat recorded: the beat a workflow call sends while it is open
// is the Flush of specs/runs (RunsWorkflow.cfg) that its executor takes only with beatWorkflow, and the call is
// a pooled run of specs/drain (DrainWorkflow.cfg) whose BusyRunsBeat holds only with it. Both models refuse the
// run under the configurations without the guard.
func TestConform_WorkflowCallBeats(t *testing.T) {
	for _, mode := range []domain.ExecutionMode{domain.ExecutionModeHTTP, domain.ExecutionModeWorker} {
		t.Run(string(mode), func(t *testing.T) {
			require.Len(t, beatWorkflowCall(t, mode), 1)
			conformWorkflowBeat(t)
		})
	}
}

// conformWorkflowBeat records a workflow call that beat while it was open, in specs/runs and specs/drain.
func conformWorkflowBeat(t *testing.T) {
	t.Helper()
	runs := wftrace.New(wftrace.Vars{}, wftrace.Set("st", "queued"), wftrace.Set("att", 1), wftrace.Set("owner", 0),
		wftrace.Set("hb", "old"))
	require.NoError(t, runs.Record("Claim", nil, wftrace.Set("st", "running"), wftrace.Set("owner", 1), wftrace.Set("hb", "fresh")))
	require.NoError(t, runs.Record("Flush", []any{1}))
	tracelog.Conform(t, runs.Log(), tracelog.Model{
		Spec: "../../specs/runs/Runs.tla", Config: "../../specs/runs/RunsWorkflow.cfg",
	})

	// r2 is the workflow run: claimed, pooled and sent while the heartbeat loop runs, then done.
	drain := wftrace.New(wftrace.Vars{}, wftrace.Set("run", map[string]any{"r1": "queued", "r2": "queued"}),
		wftrace.Set("call", map[string]any{"r1": "none", "r2": "none"}), wftrace.Set("beats", true))
	require.NoError(t, drain.See(wftrace.SetKey("run", "r2", "pooled"), wftrace.SetKey("call", "r2", "sent")))
	require.NoError(t, drain.Record("Finish", []any{"r2"}, wftrace.SetKey("run", "r2", "done")))
	tracelog.Conform(t, drain.Log(), tracelog.Model{
		Spec: "../../specs/drain/Drain.tla", Config: "../../specs/drain/DrainWorkflow.cfg", Hidden: 8,
	})
}
