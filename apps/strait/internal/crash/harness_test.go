//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// answers reports whether a GET of url got a response of any status.
func answers(ctx context.Context, client *http.Client, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return true
}

// TestHarness proves the harness itself before any kill result is trusted:
// runs finish without kills, the ledger records one effect per key, and each
// signal does what its name says.
func TestHarness(t *testing.T) {
	t.Run("LOAD-042 a broken helper fails its test", testBrokenHelpers)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI},
			{Name: "engine", Mode: ModeEngine},
		},
		Endpoint: EndpointConfig{Dedupe: true},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "harness"})
	require.NoError(t, err)

	t.Run("DUR-092 a stall waits until the due-run activation lock is free", func(t *testing.T) {
		tx, err := s.DB.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('strait:activate-due-runs', 0))`)
		require.NoError(t, err)
		worker := s.Process("engine")

		require.Error(t, s.PauseOutsideReaperCycle(ctx, worker), "paused while the activation lock was held")

		require.NoError(t, tx.Rollback(ctx))
		require.NoError(t, s.PauseOutsideReaperCycle(ctx, worker))
		require.NoError(t, worker.Resume())
	})

	t.Run("runs finish and the ledger has one effect per key without kills", func(t *testing.T) {
		accepted := make(map[string]string)
		for _, key := range []string{"h-1", "h-2", "h-3"} {
			runID, err := s.TriggerRun(ctx, jobID, key)
			require.NoError(t, err)
			accepted[key] = runID
		}
		rep, err := s.WaitFinished(ctx, accepted, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Equal(t, 3, rep.ByStatus[domain.RunStateCompleted], rep.String())
		effects := s.Endpoint.Effects()
		calls := ByKey(s.Endpoint.Calls())
		for _, runID := range accepted {
			assert.Equal(t, 1, effects[runID], "effects for run %s", runID)
			assert.Len(t, calls[runID], 1, "calls for run %s", runID)
		}
		assert.Empty(t, rep.RepeatedCallKeys, "keys dispatched again after a successful call")
	})

	t.Run("a repeated trigger key returns the first run", func(t *testing.T) {
		first, err := s.TriggerRun(ctx, jobID, "h-repeat")
		require.NoError(t, err)
		second, err := s.TriggerRun(ctx, jobID, "h-repeat")
		require.NoError(t, err)
		assert.Equal(t, first, second)
	})

	t.Run("pause stops the API answering and resume brings it back", func(t *testing.T) {
		api := s.Process("api")
		require.NoError(t, api.Pause())
		client := &http.Client{Timeout: 300 * time.Millisecond}
		paused, err := client.Get(api.BaseURL() + "/health") //nolint:noctx // bounded by the client timeout
		if err == nil {
			_ = paused.Body.Close()
		}
		require.Error(t, err, "a paused process must not answer")
		assert.True(t, api.Running(), "a paused process has not exited")

		require.NoError(t, api.Resume())
		resp, err := client.Get(api.BaseURL() + "/health") //nolint:noctx // bounded by the client timeout
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})

	t.Run("DUR-377 a paused server answers no request", func(t *testing.T) {
		const (
			rounds    = 20
			loaders   = 32
			perRound  = 50
			answerFor = 100 * time.Millisecond
		)
		api := s.Process("api")
		url := api.BaseURL() + "/health"

		// The load keeps several of the server's threads on a CPU, which is when
		// SIGSTOP takes longest to reach all of them.
		loadCtx, stopLoad := context.WithCancel(ctx)
		load := tasks.New(t)
		defer func() {
			stopLoad()
			load.Wait()
		}()
		busy := &http.Client{Timeout: answerFor, Transport: &http.Transport{MaxIdleConnsPerHost: loaders}}
		for range loaders {
			load.Go(func() {
				for loadCtx.Err() == nil {
					answers(loadCtx, busy, url)
				}
			})
		}

		client := &http.Client{Timeout: answerFor, Transport: &http.Transport{MaxIdleConnsPerHost: perRound}}
		answered := 0
		for range rounds {
			require.Eventually(t, func() bool { return answers(ctx, client, url) }, 10*time.Second, 10*time.Millisecond,
				"the resumed server did not answer")
			require.NoError(t, api.Pause())

			var round atomic.Int64
			sent := tasks.New(t)
			for range perRound {
				sent.Go(func() {
					if answers(ctx, client, url) {
						round.Add(1)
					}
				})
			}
			sent.Wait()
			answered += int(round.Load())
			require.NoError(t, api.Resume())
		}
		assert.Zero(t, answered, "requests a paused server answered, of %d", rounds*perRound)
	})

	t.Run("kill and restart keep the process name and port", func(t *testing.T) {
		w := s.Process("engine")
		starts := w.Starts()
		require.NoError(t, w.Kill())
		assert.False(t, w.Running())
		require.NoError(t, w.Start(ctx))
		assert.Equal(t, starts+1, w.Starts())
		assert.True(t, w.Running())
	})

	t.Run("terminate exits gracefully", func(t *testing.T) {
		w := s.Process("engine")
		tctx, tcancel := context.WithTimeout(ctx, 30*time.Second)
		defer tcancel()
		require.NoError(t, w.Terminate(tctx))
		assert.False(t, w.Running())
		assert.False(t, w.SelfKilled())
		require.NoError(t, w.Start(ctx))
	})

	t.Run("a run that never finishes reports ErrRunNotFinished", func(t *testing.T) {
		wctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		_, err := s.WaitRunStatus(wctx, testutil.ID("no-such-run"), func(domain.RunStateName) bool { return false })
		require.ErrorIs(t, err, ErrRunNotFinished)
	})

	t.Run("a kill point kills the worker and the loop counts it", func(t *testing.T) {
		w := s.Process("engine")
		w.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerBeforeDispatch))
		require.NoError(t, w.Restart(ctx))
		w.UnsetEnv(crashpoint.EnvVar)

		_, err := s.TriggerRun(ctx, jobID, "h-crashpoint")
		require.NoError(t, err)
		select {
		case <-w.Exited():
		case <-ctx.Done():
			t.Fatal("worker did not die at the kill point")
		}
		assert.True(t, w.SelfKilled())
		assert.Equal(t, 1, w.CrashpointHits()[crashpoint.WorkerBeforeDispatch])

		// The restart drops the kill point, so the run finishes.
		require.NoError(t, w.Start(ctx))
		rep, err := s.WaitFinished(ctx, nil, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, rep.Problems(), rep.String())
	})
}
