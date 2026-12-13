//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// runsLogged reports whether p wrote a log line with both message and runID.
func runsLogged(p *Process, message, runID string) bool {
	return slices.ContainsFunc(p.LogTail(), func(line string) bool {
		return strings.Contains(line, message) && strings.Contains(line, runID)
	})
}

// TestJobRunsStalledClaimHolder pauses a worker with SIGSTOP past its lease
// while its call is in flight, answers that call into the paused process, and
// resumes it while the worker that took the run over is still calling. The
// stalled process then writes an outcome for a claim it no longer holds.
func TestJobRunsStalledClaimHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil)})
	stalled, survivor := s.Process("worker-1"), s.Process("worker-2")

	cases := []struct {
		name         string
		key          string
		failAttempts int
		// refusal is the line the stalled process logs when its write is refused.
		refusal string
	}{
		{
			name:    "RUNS-274 a stalled claim holder's late completion is refused while the takeover runs",
			key:     "zombie-completes",
			refusal: "failed to mark run completed",
		},
		{
			name:         "RUNS-274 a stalled claim holder's late retry is refused while the takeover runs",
			key:          "zombie-retries",
			failAttempts: 1,
			refusal:      "failed to re-enqueue run",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep := s.NewEndpoint(EndpointConfig{Dedupe: true, FailAttempts: tc.failAttempts})
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: tc.key, TimeoutSecs: 600}, JobOptions{EndpointURL: ep.URL()})
			require.NoError(t, err)

			require.NoError(t, survivor.Pause())
			ep.Hold()
			runID, err := s.TriggerRun(ctx, jobID, tc.key)
			require.NoError(t, err)
			_, err = ep.WaitCalls(ctx, 1)
			require.NoError(t, err)

			require.NoError(t, survivor.Resume())
			require.NoError(t, s.PauseOutsideReaperCycle(ctx, stalled))
			// The first call is answered into the paused process; the takeover's
			// call stays in flight.
			ep.HoldFrom(2)
			_, err = ep.WaitCalls(ctx, 2)
			require.NoError(t, err, "no process took the run over")
			before, err := readRunSnapshot(ctx, s, runID)
			require.NoError(t, err)
			require.Equal(t, string(domain.RunStateRunning), before.Status)
			require.Equal(t, 2, before.Attempt)

			require.NoError(t, stalled.Resume())
			assert.Eventually(t, func() bool { return runsLogged(stalled, tc.refusal, runID) },
				30*time.Second, 100*time.Millisecond, "the stalled process did not report a refused write")
			after, err := readRunSnapshot(ctx, s, runID)
			require.NoError(t, err)
			assert.Equal(t, before, after, "the stalled process's write changed the run")

			ep.Release()
			_, err = s.WaitRunStatus(ctx, runID, isTerminal)
			require.NoError(t, err)
			rep, err := s.WaitFinished(ctx, map[string]string{tc.key: runID}, recoveryBound)
			require.NoError(t, err)
			end, err := readRunSnapshot(ctx, s, runID)
			require.NoError(t, err)
			assert.Equal(t, string(domain.RunStateCompleted), end.Status)
			assert.Equal(t, 2, end.Attempt)
			assert.Len(t, ep.CallsFor(runID), 2, "the stalled process made the run call again")
			assert.Equal(t, 1, ep.Effects()[runID], "effects at the endpoint")
			assert.Empty(t, rep.Problems(), rep.String())
		})
	}
}
