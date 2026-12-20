//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
)

// waitingEndpoint answers each dispatch by opening an event wait that expires after
// timeoutSecs, with the run token the dispatch carried.
func waitingEndpoint(t *testing.T, api *Process, timeoutSecs string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID := publicid.UUID(r.Header.Get(KeyHeader))
		req, err := http.NewRequestWithContext(r.Context(), http.MethodPost,
			api.BaseURL()+"/v2/sdk/runs/"+runID+"/wait-for-event",
			strings.NewReader(`{"event_key":"order:`+runID+`","timeout_secs":`+timeoutSecs+`}`))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		req.Header.Set("Authorization", "Bearer "+r.Header.Get("X-Run-Token"))
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Transport: publicidtest.Transport{}}).Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		w.WriteHeader(resp.StatusCode)
	}))
	t.Cleanup(srv.Close)
	return srv
}

type heldRun struct {
	Run, Wait string
	// Ends is how many times the run's timeline records a move to timed_out.
	Ends int
}

func readHeldRun(ctx context.Context, t *testing.T, s *Stack, runID string) heldRun {
	t.Helper()
	var held heldRun
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT r.state, e.status,
		       (SELECT count(*) FROM run_events v WHERE v.run_id = r.id AND v.data->>'to' = 'timed_out')
		FROM runs r JOIN run_waits e ON e.job_run_id = r.id
		WHERE r.id = $1`, runID).Scan(&held.Run, &held.Wait, &held.Ends))
	return held
}

// TestEventWaitTimeoutAcrossCrash kills the timer leader between marking an expired wait and
// ending the run it holds. The two are one write: the kill leaves neither, and the next
// process does both, once.
func TestEventWaitTimeoutAcrossCrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(4*time.Minute))
	defer cancel()
	s := Start(t, Config{Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "engine-1", Mode: ModeEngine}}})
	watchPipelines(t, s)
	worker := s.Process("engine-1")
	point := crashpoint.TimersBeforeWaitedRunTimeout

	t.Run("DUR-090 an event wait timeout survives a crash between its writes", func(t *testing.T) {
		worker.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, worker.Restart(ctx))
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "wait-timeout"},
			JobOptions{EndpointURL: waitingEndpoint(t, s.Process("api"), "3").URL})
		require.NoError(t, err)
		runID, err := s.TriggerRun(ctx, jobID, "wait-timeout-1")
		require.NoError(t, err)

		require.Eventually(t, func() bool { return worker.CrashpointHits()[point] > 0 && !worker.Running() },
			time.Minute, 100*time.Millisecond, "the timer leader never reached the kill point")
		assert.Equal(t, heldRun{Run: "waiting", Wait: "waiting"}, readHeldRun(ctx, t, s, runID),
			"the killed pass left part of its work behind")

		worker.UnsetEnv(crashpoint.EnvVar)
		ensureRunning(ctx, t, worker)
		bounded, cancelBounded := context.WithTimeout(ctx, 30*time.Second)
		defer cancelBounded()
		status, err := s.WaitRunStatus(bounded, runID, isTerminal)
		require.NoError(t, err, "the run is stuck: %+v", readHeldRun(ctx, t, s, runID))

		assert.Equal(t, domain.RunStateTimedOut, status)
		require.NoError(t, sleepCtx(ctx, 3*time.Second))
		assert.Equal(t, heldRun{Run: "timed_out", Wait: "timed_out", Ends: 1}, readHeldRun(ctx, t, s, runID))
	})
}
