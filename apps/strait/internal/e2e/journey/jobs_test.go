//go:build integration

package journey

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/publicid"
	"strait/internal/testutil/stack"
)

// TestE2E002_HTTPJobCompletes creates a job, triggers it over REST, and lets the
// real executor call the customer: the run ends completed on its first attempt,
// its events come in order, and the customer's answer is stored as the run's
// result. The run is triggered in debug mode, which is when the timeline records
// the claim as well as the end; without it a run's timeline holds its end only.
func TestE2E002_HTTPJobCompletes(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	answer := `{"greeting":"hello","n":7}`
	c := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		return reply(w, http.StatusOK, answer)
	})
	jobID := j.createJob(name("e2e002"), c.URL(), nil)

	id := j.trigger(jobID, map[string]any{"payload": map[string]any{"order": "o-1"}, "debug_mode": true})
	done := j.waitEnded(id, time.Minute)

	assert.Equal(t, "completed", done.Status)
	assert.Equal(t, 1, done.Attempt)
	assert.JSONEq(t, answer, string(done.Result), "the customer's answer is the run's result")
	calls := c.CallsFor(id)
	require.Len(t, calls, 1, "one call for one run")
	assert.JSONEq(t, `{"order":"o-1"}`, string(calls[0].Body), "the call carries the payload")
	assert.NotEmpty(t, calls[0].Header.Get("Strait-Idempotency-Key"), "the call carries the run's idempotency key")

	result := j.must(http.MethodGet, "/v2/runs/"+id+"/result", nil, http.StatusOK, nil)
	assert.Contains(t, string(result.Body), "hello", "the stored result can be downloaded")

	type move struct{ from, to string }
	var moves []move
	var at []time.Time
	for _, raw := range j.page("/v2/runs/" + id + "/events") {
		var e struct {
			Type      string    `json:"type"`
			CreatedAt time.Time `json:"created_at"`
			Data      struct {
				From string `json:"from"`
				To   string `json:"to"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(raw, &e))
		if e.Type != "state_changed" {
			continue
		}
		moves = append(moves, move{e.Data.From, e.Data.To})
		at = append(at, e.CreatedAt)
	}
	t.Logf("E2E-002 moves: %v", moves)
	assert.True(t, slices.IsSortedFunc(at, func(a, b time.Time) int { return a.Compare(b) }), "events in time order: %v", at)
	assert.Equal(t, []move{{"queued", "running"}, {"running", "completed"}}, moves, "the run's moves, in order")
}

// TestE2E004_ConcurrencyCapHolds triggers five runs of a job capped at one in
// flight: the endpoint never holds more than one call, and all five complete.
func TestE2E004_ConcurrencyCapHolds(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	c := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		time.Sleep(300 * time.Millisecond)
		return reply(w, http.StatusOK, `{}`)
	})
	jobID := j.createJob(name("e2e004"), c.URL(), map[string]any{"max_concurrency": 1})

	ids := make([]string, 5)
	for i := range ids {
		ids[i] = j.trigger(jobID, map[string]any{"payload": map[string]any{"i": i}})
	}
	for _, id := range ids {
		assert.Equal(t, "completed", j.waitEnded(id, 2*time.Minute).Status, "run %s", id)
	}

	assert.Equal(t, 1, c.MaxInFlight(), "never more than one call in flight")
	calls := c.Calls()
	assert.Len(t, calls, 5, "one call per run")
	for i := 1; i < len(calls); i++ {
		assert.False(t, calls[i].At.Before(calls[i-1].Done), "call %d began before call %d was answered", i, i-1)
	}
}

// TestE2E005_RetriesThenDeadLetter calls an endpoint that always fails: the run
// takes the attempts its retry policy allows, each after the policy's delay, and
// ends in the dead letters with the reason.
func TestE2E005_RetriesThenDeadLetter(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	c := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		return reply(w, http.StatusInternalServerError, `{"error":"broken"}`)
	})
	delays := []int{1, 2}
	jobID := j.createJob(name("e2e005"), c.URL(), map[string]any{
		"max_attempts": 3,
		"retry_policy": map[string]any{"backoff": "custom", "delays_secs": delays, "jitter_pct": 0},
	})

	id := j.trigger(jobID, nil)
	done := j.waitEnded(id, 2*time.Minute)

	assert.Equal(t, "dead_letter", done.Status)
	assert.Equal(t, 3, done.Attempt)
	assert.Equal(t, "job_error", done.FailureReason)
	assert.Contains(t, done.Error, "500", "the reason names the endpoint's answer")
	calls := c.CallsFor(id)
	require.Len(t, calls, 3, "one call per attempt")
	for i, call := range calls {
		assert.Equal(t, i+1, call.Attempt, "call %d", i)
	}
	for i, delay := range delays {
		gap := calls[i+1].At.Sub(calls[i].Done)
		// The delay is the policy's with no jitter; the reaper and the poller add to it, never take from it.
		assert.GreaterOrEqual(t, gap, time.Duration(delay)*time.Second-100*time.Millisecond,
			"attempt %d came %s after attempt %d failed, before its %d s delay", i+2, gap, i+1, delay)
	}

	var found bool
	for _, raw := range j.page("/v2/dead-letters?target_id=" + jobID) {
		var dl run
		require.NoError(t, json.Unmarshal(raw, &dl))
		if dl.ID == id {
			found = true
			assert.Equal(t, "job_error", dl.FailureReason)
			assert.Contains(t, dl.Error, "500")
		}
	}
	assert.True(t, found, "the run is listed in the dead letters")
}

// TestE2E007_CancelWhileCallInFlight cancels a run while its call is in flight
// and after it spawned a child: the run ends canceled, its call is stopped or
// its late answer ignored, and the child is canceled with it.
func TestE2E007_CancelWhileCallInFlight(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	childStarted := make(chan struct{}, 1)
	child := j.newCustomer(func(_ http.ResponseWriter, r *http.Request, _ customerCall) int {
		select {
		case childStarted <- struct{}{}:
		default:
		}
		<-r.Context().Done()
		return 0
	})
	childSlug := name("e2e007-child")
	j.createJob(childSlug, child.URL(), map[string]any{"timeout_secs": 120})

	release := make(chan struct{})
	var spawned atomic.Value
	parent := j.newCustomer(func(w http.ResponseWriter, r *http.Request, _ customerCall) int {
		runID := r.Header.Get(stack.KeyHeader)
		body, err := json.Marshal(map[string]any{"job_slug": childSlug, "payload": map[string]any{"from": "parent"}})
		if err == nil {
			req, rerr := http.NewRequestWithContext(r.Context(), http.MethodPost, j.apiURL()+"/v2/sdk/runs/"+runID+"/spawn", bytes.NewReader(body))
			if rerr == nil {
				req.Header.Set("Authorization", "Bearer "+r.Header.Get("X-Run-Token"))
				req.Header.Set("Content-Type", "application/json")
				if resp, derr := http.DefaultClient.Do(req); derr == nil {
					var out struct {
						ID string `json:"id"`
					}
					_ = json.NewDecoder(resp.Body).Decode(&out)
					_ = resp.Body.Close()
					spawned.Store(fmt.Sprintf("%d %s", resp.StatusCode, publicid.UUID(out.ID)))
				}
			}
		}
		select {
		case <-r.Context().Done():
			return 0
		case <-release:
			return reply(w, http.StatusOK, `{"late":true}`)
		}
	})
	jobID := j.createJob(name("e2e007"), parent.URL(), map[string]any{"timeout_secs": 120, "max_attempts": 1})

	id := j.trigger(jobID, nil)
	select {
	case <-childStarted:
	case <-time.After(time.Minute):
		require.FailNow(t, "the child never called its endpoint", "spawn: %v", spawned.Load())
	}
	var spawnStatus int
	var childID string
	_, err := fmt.Sscanf(spawned.Load().(string), "%d %s", &spawnStatus, &childID)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, spawnStatus, "the spawn of the child")
	require.Equal(t, "running", j.getRun(id).Status, "the parent's call is in flight")

	var canceled struct {
		Status           string `json:"status"`
		ChildrenCanceled int    `json:"children_canceled"`
	}
	j.must(http.MethodPost, "/v2/runs/"+id+"/cancel", map[string]any{"reason": "journey"}, http.StatusOK, &canceled)
	assert.Equal(t, "canceled", canceled.Status)
	assert.GreaterOrEqual(t, canceled.ChildrenCanceled, 1, "the cancel reaches the child")

	childRun := j.waitEnded(childID, time.Minute)
	assert.Equal(t, "canceled", childRun.Status, "the child is canceled with its parent")
	require.NotNil(t, childRun.ParentRunID)
	assert.Equal(t, id, *childRun.ParentRunID)

	// The engine may stop the call, or let it run and ignore what it answers: wait a while for the first, then
	// answer, which is the second.
	ended := func() bool {
		calls := parent.CallsFor(id)
		return len(calls) == 1 && !calls[0].Done.IsZero()
	}
	deadline := time.Now().Add(5 * time.Second)
	for !ended() && time.Now().Before(deadline) {
		time.Sleep(poll)
	}
	stopped := ended()
	t.Logf("E2E-007 the engine stopped the call in flight: %v", stopped)
	close(release)
	j.eventually(10*time.Second, "the parent's call to end", ended, nil)
	if !stopped {
		assert.Equal(t, http.StatusOK, parent.CallsFor(id)[0].Status, "the late answer was sent")
	}
	time.Sleep(time.Second)
	after := j.getRun(id)
	assert.Equal(t, "canceled", after.Status, "an answer after the cancel does not move the run")
	assert.NotContains(t, string(after.Result), "late", "an answer after the cancel is not stored")
	assert.Len(t, parent.CallsFor(id), 1, "a canceled run is not called again")
}

// TestE2E008_DelayAndTTL triggers a run 5 s in the future, which the customer
// sees only after the delay, and a run with a 2 s TTL that cannot start in time,
// which expires without a call.
func TestE2E008_DelayAndTTL(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	release := make(chan struct{})
	c := j.newCustomer(func(w http.ResponseWriter, r *http.Request, call customerCall) int {
		if strings.Contains(string(call.Body), `"hold"`) {
			select {
			case <-release:
			case <-r.Context().Done():
				return 0
			}
		}
		return reply(w, http.StatusOK, `{}`)
	})
	t.Cleanup(func() { close(release) })

	t.Run("delay", func(t *testing.T) {
		t.Parallel()
		j := j.on(t)
		jobID := j.createJob(name("e2e008-delay"), c.URL(), nil)
		at := time.Now().Add(5 * time.Second).UTC().Truncate(time.Millisecond)
		id := j.trigger(jobID, map[string]any{"scheduled_at": at.Format(time.RFC3339Nano)})

		first := j.getRun(id)
		assert.Equal(t, "scheduled", first.Status, "a delayed run waits scheduled")
		done := j.waitEnded(id, time.Minute)
		assert.Equal(t, "completed", done.Status)
		calls := c.CallsFor(id)
		require.Len(t, calls, 1)
		// The database clock and the test's are on one machine.
		assert.False(t, calls[0].At.Before(at.Add(-100*time.Millisecond)), "the call came at %s, before the delay ended at %s", calls[0].At, at)
		require.NotNil(t, done.StartedAt)
		assert.False(t, done.StartedAt.Before(at.Add(-100*time.Millisecond)), "the run started at %s, before %s", done.StartedAt, at)
	})

	t.Run("ttl", func(t *testing.T) {
		t.Parallel()
		j := j.on(t)
		jobID := j.createJob(name("e2e008-ttl"), c.URL(), map[string]any{"max_concurrency": 1})
		holder := j.trigger(jobID, map[string]any{"payload": map[string]any{"hold": true}})
		j.waitRun(holder, time.Minute, "is running", func(r run) bool { return r.Status == "running" })

		id := j.trigger(jobID, map[string]any{"ttl_secs": 2})
		queued := j.getRun(id)
		require.NotNil(t, queued.ExpiresAt, "a run with a TTL has an expiry")
		assert.WithinDuration(t, queued.CreatedAt.Add(2*time.Second), *queued.ExpiresAt, time.Second)

		done := j.waitEnded(id, time.Minute)
		assert.Equal(t, "expired", done.Status, "a run that could not start before its TTL expires")
		assert.Empty(t, c.CallsFor(id), "an expired run is never called")
	})
}

// TestE2E011_BulkTriggerAllOrNothing sends a bulk trigger of 100 items with one
// invalid item, which is refused whole with the item named and makes no run,
// and then a valid bulk, which makes 100 runs (RUNS-241).
func TestE2E011_BulkTriggerAllOrNothing(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e011"), c.URL(), nil)
	items := func(bad int) []map[string]any {
		out := make([]map[string]any, 100)
		for i := range out {
			out[i] = map[string]any{"payload": map[string]any{"i": i}}
		}
		if bad >= 0 {
			out[bad]["priority"] = 11
		}
		return out
	}

	refused := j.call(http.MethodPost, "/v2/jobs/"+jobID+"/bulk-trigger", map[string]any{"items": items(57)})
	assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, refused.Status, "%s", refused.Body)
	assert.Contains(t, string(refused.Body), "57", "the refusal names the bad item: %s", refused.Body)
	assert.Empty(t, j.page("/v2/runs?target_id="+jobID), "a refused bulk makes no run")

	var accepted struct {
		Created int `json:"created"`
		Total   int `json:"total"`
		Results []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"results"`
	}
	j.must(http.MethodPost, "/v2/jobs/"+jobID+"/bulk-trigger", map[string]any{"items": items(-1)}, http.StatusOK, &accepted)
	assert.Equal(t, 100, accepted.Created)
	assert.Equal(t, 100, accepted.Total)
	ids := map[string]bool{}
	for _, r := range accepted.Results {
		ids[r.ID] = true
	}
	assert.Len(t, ids, 100, "100 distinct runs")
	assert.Len(t, j.page("/v2/runs?target_id="+jobID), 100, "the runs exist")
}

// TestE2E013_CronFiresOncePerFire makes a schedule that fires every minute: each
// fire makes one run, and a fire asked for again in a minute that already fired
// makes no second run. The scheduler reads the database clock and fires only the
// latest due minute from its watermark, so no process clock moves it: the journey
// pulls the first fire to now and then waits for the next minute boundary.
func TestE2E013_CronFiresOncePerFire(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e013"), c.URL(), nil)
	var sched struct {
		ID         string     `json:"id"`
		NextFireAt *time.Time `json:"next_fire_at"`
	}
	j.must(http.MethodPost, "/v2/schedules", map[string]any{
		"name": "every-minute", "cron": "* * * * *", "target": map[string]any{"kind": "job", "id": jobID},
	}, http.StatusCreated, &sched)
	require.NotNil(t, sched.NextFireAt)

	runsOf := func() []run {
		raws := j.page("/v2/runs?schedule_id=" + sched.ID)
		out := make([]run, 0, len(raws))
		for _, raw := range raws {
			var r run
			require.NoError(t, json.Unmarshal(raw, &r))
			out = append(out, r)
		}
		return out
	}
	// firedAt reads the fire time the scheduler stored on the run.
	firedAt := func(runID string) time.Time {
		var raw struct {
			Metadata map[string]any `json:"metadata"`
		}
		j.must(http.MethodGet, "/v2/runs/"+runID, nil, http.StatusOK, &raw)
		for k, v := range raw.Metadata {
			if strings.HasSuffix(k, "scheduled_at") {
				text, _ := v.(string)
				at, err := time.Parse(time.RFC3339Nano, text)
				require.NoError(t, err, "run %s fire time %q", runID, text)
				return at
			}
		}
		require.Failf(t, "no fire time", "run %s metadata %v", runID, raw.Metadata)
		return time.Time{}
	}
	moveTo := func(expr string) time.Time {
		var at time.Time
		require.NoError(t, j.DB.QueryRow(j.ctx(),
			`UPDATE schedules SET next_fire_at = `+expr+` WHERE id = $1 RETURNING next_fire_at`, sched.ID).Scan(&at))
		return at
	}
	waitRuns := func(n int) {
		j.eventually(30*time.Second, fmt.Sprintf("%d runs of the schedule", n), func() bool { return len(runsOf()) >= n },
			func() string { return fmt.Sprintf("%d runs", len(runsOf())) })
	}

	var minute time.Time
	require.NoError(t, j.DB.QueryRow(j.ctx(), `SELECT date_trunc('minute', now())`).Scan(&minute))
	// The scheduler fires the latest due minute at or after the watermark, which is
	// next_fire_at, so the pull goes to the start of this minute.
	moveTo("date_trunc('minute', now())")
	waitRuns(1)

	again := moveTo("date_trunc('minute', now())")
	if again.Truncate(time.Minute).Equal(minute) {
		time.Sleep(3 * time.Second)
		assert.Len(t, runsOf(), 1, "a fire asked for again in a minute that already fired makes no second run")
	}
	j.eventually(90*time.Second, "the fire of the next minute", func() bool { return len(runsOf()) >= 2 },
		func() string { return fmt.Sprintf("%d runs", len(runsOf())) })
	time.Sleep(2 * time.Second)

	runs := runsOf()
	perMinute := map[string]int{}
	for _, r := range runs {
		perMinute[firedAt(r.ID).UTC().Truncate(time.Minute).Format(time.RFC3339)]++
		assert.Equal(t, "completed", j.waitEnded(r.ID, time.Minute).Status)
		assert.Len(t, c.CallsFor(r.ID), 1, "run %s called once", r.ID)
	}
	t.Logf("E2E-013 runs per fire minute: %v", perMinute)
	for at, n := range perMinute {
		assert.Equal(t, 1, n, "the fire of %s made %d runs", at, n)
	}
	for _, at := range []time.Time{minute, minute.Add(time.Minute)} {
		key := at.UTC().Format(time.RFC3339)
		assert.Contains(t, perMinute, key, "the fire of %s made a run", key)
	}
}

// TestE2E015_DebugBundleOfFailedRun downloads the debug bundle of a run that
// failed: it has the run's input, its events and every attempt, and no secret
// value, API key or run token.
func TestE2E015_DebugBundleOfFailedRun(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	var tokens atomic.Value
	c := j.newCustomer(func(w http.ResponseWriter, r *http.Request, _ customerCall) int {
		tokens.Store(r.Header.Get("X-Run-Token"))
		return reply(w, http.StatusBadGateway, `{"error":"upstream down"}`)
	})
	signingSecret := "whsec_journey_" + strings.Repeat("s", 32)
	jobID := j.createJob(name("e2e015"), c.URL(), map[string]any{
		"max_attempts": 2, "endpoint_signing_secret": signingSecret,
		"retry_policy": map[string]any{"backoff": "custom", "delays_secs": []int{1}, "jitter_pct": 0},
	})
	var key struct {
		Key string `json:"key"`
	}
	j.must(http.MethodPost, "/v2/api-keys", map[string]any{
		"name": name("e2e015-key"), "project_id": j.ProjectID(), "scopes": []string{"jobs:trigger", "runs:read"},
		"expires_in_days": 1,
	}, http.StatusCreated, &key)
	require.NotEmpty(t, key.Key)

	trigger := j.callWith(bearer(key.Key), http.MethodPost, "/v2/jobs/"+jobID+"/trigger",
		map[string]any{"payload": map[string]any{"invoice": "inv-42"}})
	require.Equal(t, http.StatusCreated, trigger.Status, "%s", trigger.Body)
	var triggered struct {
		ID string `json:"id"`
	}
	require.NoError(t, trigger.Decode(&triggered))
	done := j.waitEnded(triggered.ID, time.Minute)
	require.Equal(t, "dead_letter", done.Status)
	runToken, _ := tokens.Load().(string)
	require.NotEmpty(t, runToken, "the call carried a run token")

	// The management secret opens no bundle: the project reads it with its key.
	resp := j.callWith(bearer(key.Key), http.MethodGet, "/v2/runs/"+triggered.ID+"/debug-bundle", nil)
	require.Equal(t, http.StatusOK, resp.Status, "%s", resp.Body)
	var bundle struct {
		Run struct {
			ID      string          `json:"id"`
			Payload json.RawMessage `json:"payload"`
		} `json:"run"`
		Events   []json.RawMessage `json:"events"`
		Attempts []json.RawMessage `json:"attempts"`
	}
	require.NoError(t, resp.Decode(&bundle))
	assert.Equal(t, triggered.ID, bundle.Run.ID)
	assert.Contains(t, string(bundle.Run.Payload), "inv-42", "the bundle has the run's input")
	assert.NotEmpty(t, bundle.Events, "the bundle has the run's events")
	assert.Len(t, bundle.Attempts, 2, "the bundle has every attempt")

	body := string(resp.Body)
	for what, secret := range map[string]string{
		"the endpoint signing secret": signingSecret,
		"the API key":                 key.Key,
		"the run token":               runToken,
		"the internal secret":         j.InternalSecret(),
	} {
		assert.NotContains(t, body, secret, "the bundle holds %s", what)
	}
}

// TestE2E017_CanaryVersionSplit sends 10% of new runs to a job's new version:
// the share lands within four standard deviations of 10%, a rollback sends every
// run to the old version, and a promote of a second canary every run to the new
// one. A promote completes its canary, so the rollback comes first.
func TestE2E017_CanaryVersionSplit(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	old := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		return reply(w, http.StatusOK, `{"version":1}`)
	})
	next := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		return reply(w, http.StatusOK, `{"version":2}`)
	})
	jobID := j.createJob(name("e2e017"), old.URL(), nil)
	var updated struct {
		Version int `json:"version"`
	}
	j.must(http.MethodPatch, "/v2/jobs/"+jobID, map[string]any{"endpoint_url": next.URL()}, http.StatusOK, &updated)
	require.Equal(t, 2, updated.Version)
	j.must(http.MethodPost, "/v2/jobs/"+jobID+"/canary",
		map[string]any{"source_version": 1, "target_version": 2, "traffic_pct": 10}, http.StatusCreated, nil)

	versions := func(n int) map[int]int {
		items := make([]map[string]any, n)
		for i := range items {
			items[i] = map[string]any{"payload": map[string]any{"i": i}}
		}
		var out struct {
			Results []struct {
				ID string `json:"id"`
			} `json:"results"`
		}
		j.must(http.MethodPost, "/v2/jobs/"+jobID+"/bulk-trigger", map[string]any{"items": items}, http.StatusOK, &out)
		counts := map[int]int{}
		for _, r := range out.Results {
			counts[j.getRun(r.ID).Target.Version]++
		}
		return counts
	}

	const n = 400
	split := versions(n)
	// Each run joins the new version with probability 0.1, so the count is binomial: mean 40 and standard
	// deviation 6. Four deviations either way, 16 to 64, fails a correct split about once in 15,000 runs.
	mean, sd := n*0.1, math.Sqrt(n*0.1*0.9)
	t.Logf("E2E-017 split of %d runs: %v", n, split)
	assert.Equal(t, n, split[1]+split[2], "every run is on one of the two versions")
	assert.InDelta(t, mean, split[2], 4*sd, "runs on the new version")
	j.eventually(2*time.Minute, "the canary's runs to reach their versions' endpoints", func() bool {
		return len(old.Calls())+len(next.Calls()) >= n
	}, nil)
	assert.Len(t, next.Calls(), split[2], "each run calls its version's endpoint")

	j.must(http.MethodPost, "/v2/jobs/"+jobID+"/canary/rollback", nil, http.StatusOK, nil)
	assert.Equal(t, map[int]int{1: 50}, versions(50), "a rolled back canary sends every run to the old version")

	j.must(http.MethodPost, "/v2/jobs/"+jobID+"/canary",
		map[string]any{"source_version": 1, "target_version": 2, "traffic_pct": 10}, http.StatusCreated, nil)
	j.must(http.MethodPatch, "/v2/jobs/"+jobID+"/canary", map[string]any{"traffic_pct": 100}, http.StatusOK, nil)
	assert.Equal(t, map[int]int{2: 50}, versions(50), "a promoted canary sends every run to the new version")
}

// TestE2E018_ProjectLimitRefusesTrigger gives every project a limit of three
// runs a day from config: the fourth trigger is refused 429 limit_exceeded with
// the limit in its body, and the usage meters show the three runs.
func TestE2E018_ProjectLimitRefusesTrigger(t *testing.T) {
	t.Parallel()
	j := start(t, map[string]string{"USAGE_LIMITS": `{"default":{"runs_per_day":3}}`})
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e018"), c.URL(), nil)
	for range 3 {
		j.trigger(jobID, nil)
	}

	refused := j.call(http.MethodPost, "/v2/jobs/"+jobID+"/trigger", map[string]any{})
	require.Equal(t, http.StatusTooManyRequests, refused.Status, "%s", refused.Body)
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Kind    string `json:"kind"`
			Limit   *int64 `json:"limit"`
			Current *int64 `json:"current"`
		} `json:"error"`
	}
	require.NoError(t, refused.Decode(&envelope))
	body := envelope.Error
	assert.Equal(t, "limit_exceeded", body.Code)
	assert.Equal(t, "runs_per_day", body.Kind)
	if assert.NotNil(t, body.Limit) && assert.NotNil(t, body.Current) {
		assert.EqualValues(t, 3, *body.Limit)
		assert.EqualValues(t, 3, *body.Current)
	}
	assert.Len(t, j.page("/v2/runs?target_id="+jobID), 3, "the refused trigger made no run")

	type limitRow struct {
		Key       string `json:"key"`
		Meter     string `json:"meter"`
		Limit     int64  `json:"limit"`
		Used      int64  `json:"used"`
		Remaining int64  `json:"remaining"`
	}
	read := func() (meters struct {
		Limits []limitRow `json:"limits"`
		Meters []struct {
			Meter  string `json:"meter"`
			Amount int64  `json:"amount"`
		} `json:"meters"`
	},
	) {
		j.must(http.MethodGet, "/v2/usage/meters?project_id="+j.ProjectID(), nil, http.StatusOK, &meters)
		return meters
	}
	runsLimit := func() (limitRow, bool) {
		for _, l := range read().Limits {
			if l.Key == "runs_per_day" {
				return l, true
			}
		}
		return limitRow{}, false
	}
	first, limitSeen := runsLimit()
	require.True(t, limitSeen, "the meters show the limit that was hit")
	t.Logf("E2E-018 runs_per_day right after the refusal: %+v", first)
	// The limit's used count comes from a count cache that run admission does not
	// move (see the report of E2E-018), so it is read again until the cache's
	// 30 second life ends.
	j.eventually(45*time.Second, "the meters to count the three runs against the limit", func() bool {
		l, _ := runsLimit()
		return l.Used == 3
	}, func() string { l, _ := runsLimit(); return fmt.Sprintf("%+v", l) })
	l, _ := runsLimit()
	assert.EqualValues(t, 3, l.Limit)
	assert.EqualValues(t, 3, l.Used)
	assert.EqualValues(t, 0, l.Remaining)
	var runsMetered bool
	for _, m := range read().Meters {
		if m.Meter == "runs" {
			runsMetered = true
			assert.EqualValues(t, 3, m.Amount)
		}
	}
	assert.True(t, runsMetered, "the meters show the runs")
}

// TestE2E019_APIKeyLifecycle creates an API key, uses it, rotates it with a
// three second grace in which the old key still works and after which it is
// refused, and revokes the new one, which is then refused too.
func TestE2E019_APIKeyLifecycle(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e019"), c.URL(), nil)
	var created struct {
		ID  string `json:"id"`
		Key string `json:"key"`
	}
	j.must(http.MethodPost, "/v2/api-keys", map[string]any{
		"name": name("e2e019-key"), "project_id": j.ProjectID(), "scopes": []string{"jobs:read", "jobs:trigger"},
		"expires_in_days": 1,
	}, http.StatusCreated, &created)

	use := func(key string) int {
		return j.callWith(bearer(key), http.MethodPost, "/v2/jobs/"+jobID+"/trigger", map[string]any{}).Status
	}
	require.Equal(t, http.StatusCreated, use(created.Key), "a new key triggers")
	require.Equal(t, http.StatusOK, j.callWith(bearer(created.Key), http.MethodGet, "/v2/jobs/"+jobID, nil).Status, "a new key reads")

	var rotated struct {
		NewKeyID       string    `json:"new_key_id"`
		OldKeyID       string    `json:"old_key_id"`
		Key            string    `json:"key"`
		GraceExpiresAt time.Time `json:"grace_expires_at"`
	}
	// A grace of zero or less means the default hour, so the shortest grace is one second.
	rotatedAt := time.Now()
	j.must(http.MethodPost, "/v2/api-keys/"+created.ID+"/rotate", map[string]any{"grace_period_secs": 3}, http.StatusCreated, &rotated)
	assert.Equal(t, created.ID, rotated.OldKeyID)
	assert.NotEqual(t, created.Key, rotated.Key)
	assert.WithinDuration(t, rotatedAt.Add(3*time.Second), rotated.GraceExpiresAt, 2*time.Second)
	assert.Equal(t, http.StatusCreated, use(rotated.Key), "the rotated key triggers")
	if time.Now().Before(rotated.GraceExpiresAt.Add(-time.Second)) {
		assert.Equal(t, http.StatusCreated, use(created.Key), "the old key works during its grace")
	}
	j.eventually(30*time.Second, "the old key to be refused once its grace ends", func() bool {
		return use(created.Key) == http.StatusUnauthorized
	}, nil)
	assert.False(t, time.Now().Before(rotated.GraceExpiresAt), "the old key was refused before its grace ended")
	assert.Equal(t, http.StatusCreated, use(rotated.Key), "the rotated key still triggers")

	j.must(http.MethodDelete, "/v2/api-keys/"+rotated.NewKeyID, nil, http.StatusNoContent, nil)
	j.eventually(30*time.Second, "the revoked key to be refused", func() bool {
		return use(rotated.Key) == http.StatusUnauthorized
	}, nil)
}
