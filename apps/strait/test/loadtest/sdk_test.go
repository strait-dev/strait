//go:build loadtest && integration

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// SDK seeding helpers

// seedExecutingRun creates a run and transitions it to executing status,
// returning (runID, runToken). SDK endpoints typically require executing runs.
func seedExecutingRun(t *testing.T, jobID string) (runID, runToken string) {
	t.Helper()
	runID = seedRun(t, jobID)
	ctx := context.Background()

	err := testStore.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{
		"started_at": time.Now().UTC(),
	})
	require.NoError(t,

		err)

	return runID, mintRunToken(t, runID)
}

// seedManyExecutingRuns creates n executing runs and returns parallel slices of
// (runIDs, runTokens).
func seedManyExecutingRuns(t *testing.T, jobID string, n int) (runIDs, runTokens []string) {
	t.Helper()
	ids := make([]string, n)
	tokens := make([]string, n)
	for i := range n {
		ids[i], tokens[i] = seedExecutingRun(t, jobID)
		if i > 0 && i%100 == 0 {
			t.Logf("seeded %d/%d executing runs", i, n)
		}
	}
	return ids, tokens
}

// SDK Log

func TestSDK_Log(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/events", runToken, func() []byte {
		return fmt.Appendf(nil, `{"events":[{"message":"load test log %s","level":"info","data":{"iter":true}}]}`, newID())
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-log", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-log", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-log", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Progress

func TestSDK_Progress(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	var counter atomic.Int64
	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/progress", runToken, func() []byte {
		n := counter.Add(1)
		pct := float64(n%100) + 0.5
		return fmt.Appendf(nil, `{"percent":%.1f,"message":"step %d","step":"phase-%d","eta_secs":%d}`,
			pct, n, n%5, 60-n%60)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-progress", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-progress", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-progress", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Annotate

func TestSDK_Annotate(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	var counter atomic.Int64
	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/events", runToken, func() []byte {
		n := counter.Add(1)
		return fmt.Appendf(nil, `{"events":[{"annotations":{"env":"prod","region":"us-east-%d","version":"v%d"}}]}`, n%4, n)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-annotate", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-annotate", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-annotate", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Heartbeat

func TestSDK_Heartbeat(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/heartbeat", runToken, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-heartbeat", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-heartbeat", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-heartbeat", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Checkpoint

func TestSDK_Checkpoint(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	var counter atomic.Int64
	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/checkpoints", runToken, func() []byte {
		n := counter.Add(1)
		return fmt.Appendf(nil, `{"state":{"cursor":%d,"batch_size":100,"offset":%d}}`, n, n*100)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-checkpoint", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-checkpoint", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-checkpoint", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Output

func TestSDK_Output(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	var counter atomic.Int64
	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/outputs", runToken, func() []byte {
		n := counter.Add(1)
		return fmt.Appendf(nil,
			`{"output_key":"result-%d","value":{"score":%d,"label":"output-%d"}}`,
			n, n%100, n,
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-output", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-output", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-output", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Complete

func TestSDK_Complete(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	// Each complete request consumes a run (terminal transition), so we need
	// a pool of executing runs and rotate through them. After all are consumed,
	// subsequent requests will 404/409; that's expected under stress.
	const poolSize = 500
	runIDs, runTokens := seedManyExecutingRuns(t, jobID, poolSize)

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(runIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/sdk/runs/" + runIDs[pos] + "/complete"
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + runTokens[pos]},
			"Content-Type":  []string{"application/json"},
		}
		tgt.Body = []byte(`{"result":{"ok":true}}`)
		return nil
	}

	// Only baseline: complete is a destructive operation. High success rate
	// only for the first poolSize requests; after that expect conflicts.
	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-complete", tgt, withRate(50), withDuration(8*time.Second))
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}

// SDK Fail

func TestSDK_Fail(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	const poolSize = 500
	runIDs, runTokens := seedManyExecutingRuns(t, jobID, poolSize)

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(runIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/sdk/runs/" + runIDs[pos] + "/fail"
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + runTokens[pos]},
			"Content-Type":  []string{"application/json"},
		}
		tgt.Body = fmt.Appendf(nil, `{"error":"load test failure %d"}`, i)
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-fail", tgt, withRate(50), withDuration(8*time.Second))
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}

// SDK Spawn

func TestSDK_Spawn(t *testing.T) {
	projectID := newProject(t)
	// Parent job for spawning
	parentJobID := seedJob(t, projectID)
	// Child job that gets spawned, must exist before spawn call
	childSlug := "child-" + newID()
	httpDo(t, "POST", "/v2/jobs/", fmt.Sprintf(
		`{"project_id":%q,"name":"child-%s","slug":%q,"endpoint_url":"https://example.com/child","max_attempts":1,"timeout_secs":30}`,
		projectID, childSlug, childSlug,
	), nil)

	runID, runToken := seedExecutingRun(t, parentJobID)

	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/spawn", runToken, func() []byte {
		return fmt.Appendf(nil,
			`{"job_slug":"%s","project_id":"%s","payload":{"spawned":"%s"}}`,
			childSlug, projectID, newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-spawn", tgt, withRate(30), withDuration(8*time.Second))
		assertSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-spawn", tgt, withRate(200), withWorkers(20))
		assertNoServerErrors(t, m)
	})
}

// SDK Continue

func TestSDK_Continue(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	// Continue is a terminal-like operation: it completes the current run and
	// queues a continuation. Each run can only be continued once.
	const poolSize = 300
	runIDs, runTokens := seedManyExecutingRuns(t, jobID, poolSize)

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(runIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/sdk/runs/" + runIDs[pos] + "/continue"
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + runTokens[pos]},
			"Content-Type":  []string{"application/json"},
		}
		tgt.Body = fmt.Appendf(nil, `{"payload":{"step":%d}}`, i)
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-continue", tgt, withRate(30), withDuration(8*time.Second))
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}

// SDK WaitForEvent

func TestSDK_WaitForEvent(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	// Each wait-for-event transitions run to waiting (one-time operation per run),
	// and requires unique event keys. Use a pool of executing runs.
	const poolSize = 200
	runIDs, runTokens := seedManyExecutingRuns(t, jobID, poolSize)

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(runIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/sdk/runs/" + runIDs[pos] + "/wait-for-event"
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + runTokens[pos]},
			"Content-Type":  []string{"application/json"},
		}
		// Each event key must be unique to avoid conflicts.
		tgt.Body = fmt.Appendf(nil, `{"event_key":"load:%s","timeout_secs":3600}`, newID())
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-wait-for-event", tgt, withRate(20), withDuration(8*time.Second))
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}

// SDK Concurrent Multi-Endpoint (mixed workload)

func TestSDK_ConcurrentMixedOperations(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	// Rotate through non-destructive SDK operations on the same run.
	endpoints := []struct {
		path string
		body string
	}{
		{"/v2/sdk/runs/" + runID + "/events", `{"events":[{"message":"mixed load test"}]}`},
		{"/v2/sdk/runs/" + runID + "/heartbeat", ""},
		{"/v2/sdk/runs/" + runID + "/progress", `{"percent":50,"message":"halfway"}`},
		{"/v2/sdk/runs/" + runID + "/checkpoints", `{"state":{"cursor":1}}`},
		{"/v2/sdk/runs/" + runID + "/outputs", `{"output_key":"mixed","value":{"ok":true}}`},
		{"/v2/sdk/runs/" + runID + "/events", `{"events":[{"annotations":{"env":"test"}}]}`},
	}

	var counter atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := counter.Add(1) - 1
		ep := endpoints[i%int64(len(endpoints))]
		tgt.Method = "POST"
		tgt.URL = baseURL + ep.path
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + runToken},
			"Content-Type":  []string{"application/json"},
		}
		if ep.body != "" {
			tgt.Body = []byte(ep.body)
		}
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-mixed", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-mixed", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-mixed", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// SDK Rapid Heartbeat (high-frequency single-endpoint)

func TestSDK_RapidHeartbeat(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	tgt := newBearerTargeter("POST", "/v2/sdk/runs/"+runID+"/heartbeat", runToken, nil)

	// Heartbeat is expected to handle very high frequency from long-running jobs.
	t.Run("baseline-high-freq", func(t *testing.T) {
		m := runBaseline(t, "sdk-rapid-heartbeat", tgt, withRate(500))
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-rapid-heartbeat", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

// SDK Multi-Run Log Fan-Out (many runs logging concurrently)

func TestSDK_MultiRunLogFanOut(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	const numRuns = 50
	runIDs, runTokens := seedManyExecutingRuns(t, jobID, numRuns)

	var counter atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := counter.Add(1) - 1
		pos := i % int64(len(runIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/sdk/runs/" + runIDs[pos] + "/events"
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + runTokens[pos]},
			"Content-Type":  []string{"application/json"},
		}
		tgt.Body = fmt.Appendf(nil, `{"events":[{"message":"fan-out log %d from run %d"}]}`, i, pos)
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "sdk-log-fanout", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "sdk-log-fanout", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "sdk-log-fanout", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

// TestSDK_HeartbeatFlood is LOAD-016: many runs beat at once, and no accepted heartbeat is dropped. After
// the flood, each run's open attempt holds a heartbeat_at no earlier than the last heartbeat it was answered
// 200 for, less the clock tolerance between this process and the database.
func TestSDK_HeartbeatFlood(t *testing.T) {
	runs := envInt("LOADTEST_HEARTBEAT_RUNS", 50)   // full: 1,000 runs
	beats := envInt("LOADTEST_HEARTBEAT_BEATS", 40) // heartbeats sent by each run
	tolerance := envDuration("LOADTEST_HEARTBEAT_CLOCK_SKEW", time.Second)

	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runIDs, runTokens := seedManyExecutingRuns(t, jobID, runs)

	lastOK := make([]time.Time, runs)
	codes := make([]map[int]int, runs)
	errs := make([]error, runs)
	start := time.Now()
	group := tasks.New(t)
	for i := range runs {
		codes[i] = map[int]int{}
		group.Go(func() {
			for range beats {
				sentAt := time.Now()
				req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
					baseURL+"/v2/sdk/runs/"+runIDs[i]+"/heartbeat", http.NoBody)
				if err != nil {
					errs[i] = err
					return
				}
				req.Header.Set("Authorization", "Bearer "+runTokens[i])
				resp, err := httpClient.Do(req)
				if err != nil {
					errs[i] = err
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				codes[i][resp.StatusCode]++
				if resp.StatusCode == http.StatusOK {
					lastOK[i] = sentAt
				}
			}
		})
	}
	group.Wait()
	require.NoError(t, errors.Join(errs...))
	took := time.Since(start)

	total := map[int]int{}
	for _, c := range codes {
		for code, n := range c {
			total[code] += n
		}
	}
	dropped, missing := 0, 0
	for i, runID := range runIDs {
		if lastOK[i].IsZero() {
			continue
		}
		var beat *time.Time
		require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
			`SELECT max(heartbeat_at) FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, runID).Scan(&beat))
		switch {
		case beat == nil:
			missing++
		case beat.Before(lastOK[i].Add(-tolerance)):
			dropped++
			t.Logf("LOAD-016 run %s: heartbeat_at %s is before the last accepted heartbeat sent at %s", runID, beat, lastOK[i])
		}
	}
	t.Logf("LOAD-016 %d runs x %d heartbeats in %s (%.0f/s): codes=%v runs without a heartbeat_at=%d runs whose last heartbeat was dropped=%d",
		runs, beats, took, float64(runs*beats)/took.Seconds(), total, missing, dropped)
	assert.Equal(t, runs*beats, total[http.StatusOK], "LOAD-016: a heartbeat of an open attempt was refused")
	assert.Zero(t, missing, "LOAD-016: a run's open attempt holds no heartbeat_at after the flood")
	assert.Zero(t, dropped, "LOAD-016: an accepted heartbeat was not written")
}
