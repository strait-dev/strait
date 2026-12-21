//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil/tasks"
)

// probe is one request to a process's HTTP listener.
func probe(ctx context.Context, p *Process, path, secret string, project ...string) (status int, body string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.BaseURL()+path, http.NoBody)
	if err != nil {
		return 0, "", err
	}
	if secret != "" {
		req.Header.Set("X-Internal-Secret", secret)
	}
	for _, id := range project {
		req.Header.Set("X-Project-Id", id)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second, Transport: publicidtest.Transport{}}).Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	read, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(read), err
}

// TestModeSmoke runs the shipped command in every mode at once, on one database,
// and looks at each process from outside as a load balancer and an operator do.
func TestModeSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	split, splitAddrs, err := GatewayProcesses(1)
	require.NoError(t, err)
	inProcess, allAddrs, err := InProcessGateways(1)
	require.NoError(t, err)
	inProcess[0].Name = "all"
	s := Start(t, Config{
		Processes: append(split, inProcess...),
		Env:       map[string]string{"DB_MAX_CONNS": "16"},
		Endpoint:  EndpointConfig{Dedupe: true},
	})

	answers := func(t *testing.T, name, path, secret string, want int) {
		t.Helper()
		status, body, err := probe(ctx, s.Process(name), path, secret)
		require.NoError(t, err, "%s %s", name, path)
		assert.Equal(t, want, status, "%s %s: %s", name, path, body)
	}

	t.Run("WRK-218 each mode answers on its own listener and nowhere else", func(t *testing.T) {
		for _, name := range []string{"api", "all"} {
			answers(t, name, "/health", "", http.StatusOK)
			answers(t, name, "/health/ready", "", http.StatusOK)
			answers(t, name, "/metrics", "", http.StatusUnauthorized)
			answers(t, name, "/metrics", s.InternalSecret(), http.StatusOK)
			answers(t, name, "/v2/jobs", "", http.StatusUnauthorized)
		}
		for _, name := range []string{"engine", "gateway-1"} {
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				status, body, err := probe(ctx, s.Process(name), "/readyz", "")
				if assert.NoError(c, err) {
					assert.Equal(c, http.StatusOK, status, body)
				}
			}, 10*time.Second, 50*time.Millisecond)
			answers(t, name, "/livez", "", http.StatusOK)
			answers(t, name, "/metrics", "", http.StatusUnauthorized)
			answers(t, name, "/metrics", s.InternalSecret(), http.StatusOK)
			answers(t, name, "/v2/jobs", s.InternalSecret(), http.StatusNotFound)
		}
		for _, addr := range []string{splitAddrs[0], allAddrs[0]} {
			conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", addr)
			require.NoError(t, err)
			require.NoError(t, conn.Close())
		}
	})

	t.Run("WRK-218 the health command of a container finds the listener of its mode", func(t *testing.T) {
		for _, name := range []string{"api", "engine", "gateway-1", "all"} {
			p := s.Process(name)
			env := p.BaseEnv()
			maps.Copy(env, map[string]string{"MODE": string(p.Spec().Mode), "PORT": portOf(t, p), "OPS_PORT": portOf(t, p)})
			cmd := exec.CommandContext(ctx, p.BinaryPath(), "health", "--quiet")
			cmd.Env = os.Environ()
			for k, v := range env {
				cmd.Env = append(cmd.Env, k+"="+v)
			}
			out, err := cmd.CombinedOutput()
			assert.NoError(t, err, "%s: %s", name, out)
		}
	})

	t.Run("WRK-217 the renamed worker mode is refused and names engine", func(t *testing.T) {
		cmd := exec.CommandContext(ctx, s.Process("api").BinaryPath(), "serve", "--mode", "worker")
		cmd.Env = os.Environ()
		for k, v := range s.Process("api").BaseEnv() {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		out, err := cmd.CombinedOutput()
		require.Error(t, err)
		assert.Contains(t, string(out), `renamed to "engine"`)
	})

	// Last, because no process runs after it.
	t.Run("WRK-219 a stopped process exits with code 0 in every mode, and one that fails does not", func(t *testing.T) {
		for _, name := range []string{"all", "gateway-1", "engine", "api"} {
			p := s.Process(name)
			tctx, tcancel := context.WithTimeout(ctx, time.Minute)
			require.NoError(t, p.Terminate(tctx), name)
			tcancel()
			assert.Zero(t, p.ExitCode(), "%s", name)
			p.SetEnv("DATABASE_URL", "not a database url")
			require.Error(t, p.Start(ctx), name)
			assert.Positive(t, p.ExitCode(), "%s", name)
		}
	})
}

func portOf(t *testing.T, p *Process) string {
	t.Helper()
	_, port, err := net.SplitHostPort(p.BaseURL()[len("http://"):])
	require.NoError(t, err)
	return port
}

// TestModeDrain stops an engine and a gateway while each has a run in flight. The
// process refuses new traffic, stays alive for its liveness check, and lets the
// run finish where it started.
func TestModeDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	specs, addrs, err := GatewayProcesses(1)
	require.NoError(t, err)
	s := Start(t, Config{
		Processes: specs,
		Env:       map[string]string{"WORKER_DRAIN_TIMEOUT": "30s"},
		Endpoint:  EndpointConfig{Dedupe: true},
	})

	// drain stops the process named, releases the held run once the process
	// refuses traffic, and returns the run as it ended.
	drain := func(t *testing.T, name, runID string, release func()) runSnapshot {
		t.Helper()
		p := s.Process(name)
		stopping := tasks.New(t)
		var stopErr error
		stopping.Go(func() {
			tctx, tcancel := context.WithTimeout(ctx, time.Minute)
			defer tcancel()
			stopErr = p.Terminate(tctx)
		})
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			status, body, err := probe(ctx, p, "/readyz", "")
			if assert.NoError(c, err) {
				assert.Equal(c, http.StatusServiceUnavailable, status)
				assert.Contains(c, body, "draining")
			}
		}, 10*time.Second, 20*time.Millisecond, "%s did not refuse traffic", name)
		status, _, err := probe(ctx, p, "/livez", "")
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status, "a draining %s is alive", name)
		require.True(t, p.Running(), "%s left with a run in flight", name)

		release()
		stopping.Wait()
		require.NoError(t, stopErr)
		assert.Zero(t, p.ExitCode(), "%s drained and stopped, which is no failure", name)
		_, err = s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		snap, err := readRunSnapshot(ctx, s, runID)
		require.NoError(t, err)
		require.NoError(t, p.Start(ctx))
		return snap
	}

	t.Run("WRK-219 an engine finishes the call it has in flight", func(t *testing.T) {
		gate := s.NewGate()
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "drain-engine", TimeoutSecs: 60}, JobOptions{EndpointURL: gate.URL()})
		require.NoError(t, err)
		gate.Hold()
		runID, err := s.TriggerRun(ctx, jobID, "drain-engine-1")
		require.NoError(t, err)
		_, err = gate.WaitCalls(ctx, 1)
		require.NoError(t, err)

		snap := drain(t, "engine", runID, gate.Release)
		assert.Equal(t, string(domain.RunStateCompleted), snap.Status)
		assert.Equal(t, 1, snap.Attempt)
		assert.Len(t, gate.Calls(), 1, "the call was made once")
	})

	t.Run("WRK-219 a gateway takes the result of the task it has in flight", func(t *testing.T) {
		key, err := s.CreateAPIKey(ctx, "drain-worker", []string{WorkerScope})
		require.NoError(t, err)
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "drain-gateway", TimeoutSecs: 60}, JobOptions{
			Fields: map[string]any{"dispatch_mode": "worker", "queue_name": workerQueue},
		})
		require.NoError(t, err)
		g := gatewayStack{Stack: s, addrs: addrs, apiKey: key, jobID: jobID}
		w := g.worker(ctx, t, "draining-worker", addrs, nil)
		w.Hold()
		runID, err := s.TriggerRun(ctx, jobID, "drain-gateway-1")
		require.NoError(t, err)
		_, err = w.WaitTasks(ctx, 1)
		require.NoError(t, err)

		snap := drain(t, "gateway-1", runID, w.Release)
		assert.Equal(t, string(domain.RunStateCompleted), snap.Status)
		assert.Equal(t, 1, snap.Attempt)
		assert.Len(t, tasksFor(runID, w), 1, "the task was assigned once")
	})
}
