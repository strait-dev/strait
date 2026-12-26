//go:build loadtest && integration

package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/testutil/tasks"
)

// Sizes and bounds of the rows in this file. Each is a setting with a small default; the comment names the
// row's full size where the matrix gives one.
var (
	// LOAD-013 and LOAD-017: the per-key limit the server starts with, a request each window of
	// rateLimitWindowSecs seconds.
	rateLimitPerWindow = envInt("LOADTEST_RATE_LIMIT", 20)
	rateLimitWindow    = envInt("LOADTEST_RATE_LIMIT_WINDOW_SECS", 2)
	// LOAD-013: the read rate sent above the limit, and for how long (full: 5,000/s for 15 s, the stress tier).
	rateLimitStressRate     = envInt("LOADTEST_RATE_LIMIT_STRESS_RATE", 200)
	rateLimitStressDuration = envDuration("LOADTEST_RATE_LIMIT_STRESS_DURATION", 10*time.Second)
	// LOAD-017: the steady phase after the burst, at half the limit.
	rateLimitSteadyDuration = envDuration("LOADTEST_RATE_LIMIT_STEADY_DURATION", 10*time.Second)
	// LOAD-018: items in one bulk call (the row's size is 1,000) and the time the call may take.
	bulkItems = envInt("LOADTEST_BULK_ITEMS", 1000)
	bulkBound = envDuration("LOADTEST_BULK_BOUND", 5*time.Second)
	// LOAD-019: parallel triggers on one job (the row's size is 200) and the job's concurrency cap.
	capTriggers = envInt("LOADTEST_CAP_TRIGGERS", 200)
	capLimit    = envInt("LOADTEST_CAP_LIMIT", 5)
	capDelay    = envDuration("LOADTEST_CAP_DELAY", 100*time.Millisecond)
	capDrain    = envDuration("LOADTEST_CAP_DRAIN", 2*time.Minute)
)

// limitedStack starts a P0 stack with the per-key rate limit on at a low value, and returns it with an API
// key of its project. An internal secret caller is never rate limited, so the requests of these rows go
// with the key.
func limitedStack(t *testing.T) (stack *p0Stack, key string) {
	t.Helper()
	stack = startP0Stack(t, map[string]string{
		"DEFAULT_API_KEY_RATE_LIMIT":       strconv.Itoa(rateLimitPerWindow),
		"DEFAULT_API_KEY_RATE_WINDOW_SECS": strconv.Itoa(rateLimitWindow),
	})
	ensureWritesProject(t, stack)
	var created struct {
		Key string `json:"key"`
	}
	stack.do(t, http.MethodPost, "/v2/api-keys/", map[string]any{
		"project_id": stack.ProjectID, "name": "loadtest-rate-limit-" + newID(), "scopes": []string{"*"}, "expires_in_days": 1,
	}, &created)
	require.NotEmpty(t, created.Key)
	return stack, created.Key
}

// keyAnswer is one answer to a request sent with an API key.
type keyAnswer struct {
	Status int
	Header http.Header
}

// sendWithKey sends one request with the API key and returns its status and headers.
func (s *p0Stack) sendWithKey(ctx context.Context, method, path, key string, body any) (keyAnswer, error) {
	var reader io.Reader = http.NoBody
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return keyAnswer{}, fmt.Errorf("marshal %s %s: %w", method, path, err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.URL+path, reader)
	if err != nil {
		return keyAnswer{}, fmt.Errorf("build %s %s: %w", method, path, err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return keyAnswer{}, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return keyAnswer{Status: resp.StatusCode, Header: resp.Header.Clone()}, nil
}

// TestRateLimitedStress is LOAD-013: reads sent with one API key far above its limit are refused with 429,
// never with a 5xx, and the server keeps running.
func TestRateLimitedStress(t *testing.T) {
	stack, key := limitedStack(t)
	target := vegeta.Target{
		Method: http.MethodGet,
		URL:    stack.URL + "/v2/jobs/",
		Header: http.Header{"Authorization": []string{"Bearer " + key}},
	}
	m := doAttack(t, "LOAD-013 rate limited stress", vegeta.NewStaticTargeter(target),
		vegeta.ConstantPacer{Freq: rateLimitStressRate, Per: time.Second}, rateLimitStressDuration, 32)

	refused := m.StatusCodes["429"]
	t.Logf("LOAD-013 limit=%d per %ds rate=%d/s for %s: requests=%d codes=%v alive=%t",
		rateLimitPerWindow, rateLimitWindow, rateLimitStressRate, rateLimitStressDuration, m.Requests, m.StatusCodes, stack.alive())
	assert.Positive(t, refused, "LOAD-013: a load far above the key's limit got no 429")
	assert.Positive(t, m.StatusCodes["200"], "LOAD-013: no request within the limit was answered")
	for code, n := range m.StatusCodes {
		assert.Falsef(t, code != "200" && code != "429", "LOAD-013: %d answers had status %s, want only 200 and 429", n, code)
	}
	assert.True(t, stack.alive(), "LOAD-013: the server died under the load")
	assert.True(t, stack.healthy(), "LOAD-013: the server does not answer its health check after the load")
}

// TestRateLimitBurstThenSteady is LOAD-017: a burst of four windows' worth of requests at once is cut at
// the limit with 429s that carry the limit headers, and a steady load at half the limit after it is never
// refused.
func TestRateLimitBurstThenSteady(t *testing.T) {
	stack, key := limitedStack(t)
	ctx := t.Context()

	burst := 4 * rateLimitPerWindow
	answers := make([]keyAnswer, burst)
	errs := make([]error, burst)
	burstStart := time.Now()
	group := tasks.New(t)
	for i := range burst {
		group.Go(func() {
			answers[i], errs[i] = stack.sendWithKey(ctx, http.MethodGet, "/v2/jobs/", key, nil)
		})
	}
	group.Wait()
	require.NoError(t, errors.Join(errs...))
	burstTook := time.Since(burstStart)

	codes := map[int]int{}
	for _, a := range answers {
		codes[a.Status]++
		if a.Status != http.StatusTooManyRequests {
			continue
		}
		assert.Equal(t, strconv.Itoa(rateLimitPerWindow), a.Header.Get("X-Ratelimit-Limit"), "LOAD-017: a 429 without the limit header")
		assert.NotEmpty(t, a.Header.Get("X-Ratelimit-Remaining"), "LOAD-017: a 429 without the remaining header")
		assert.NotEmpty(t, a.Header.Get("Retry-After"), "LOAD-017: a 429 without Retry-After")
	}
	t.Logf("LOAD-017 burst of %d in %s with limit %d per %ds: codes=%v", burst, burstTook, rateLimitPerWindow, rateLimitWindow, codes)
	assert.Positive(t, codes[http.StatusTooManyRequests], "LOAD-017: a burst of four windows' worth got no 429")
	// A burst that crosses one window boundary may take two windows' worth.
	windows := 1 + int(burstTook/(time.Duration(rateLimitWindow)*time.Second))
	assert.LessOrEqualf(t, codes[http.StatusOK], (windows+1)*rateLimitPerWindow,
		"LOAD-017: the burst got more 200s than %d windows allow", windows+1)
	assert.Equal(t, burst, codes[http.StatusOK]+codes[http.StatusTooManyRequests], "LOAD-017: the burst got answers other than 200 and 429")

	// The burst's window ends before the steady phase starts.
	time.Sleep(time.Duration(rateLimitWindow+1) * time.Second)
	interval := time.Duration(2*rateLimitWindow) * time.Second / time.Duration(rateLimitPerWindow)
	steady := map[int]int{}
	for end := time.Now().Add(rateLimitSteadyDuration); time.Now().Before(end); time.Sleep(interval) {
		answer, err := stack.sendWithKey(ctx, http.MethodGet, "/v2/jobs/", key, nil)
		require.NoError(t, err)
		steady[answer.Status]++
	}
	t.Logf("LOAD-017 steady at one request every %s for %s: codes=%v", interval, rateLimitSteadyDuration, steady)
	assert.Positive(t, steady[http.StatusOK])
	assert.Zero(t, len(steady)-1, "LOAD-017: a steady load at half the limit got answers other than 200: %v", steady)
	assert.True(t, stack.alive(), "LOAD-017: the server died")
}

// TestBulkTriggerThousand is LOAD-018: one bulk call of a thousand items answers within its bound with a
// distinct run for each item, and every run is written.
func TestBulkTriggerThousand(t *testing.T) {
	stack := startP0Stack(t, map[string]string{
		"MAX_BULK_TRIGGER_ITEMS":              strconv.Itoa(max(bulkItems, 500)),
		"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
		"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
	})
	jobID := stack.createHTTPJob(t, "load-018-bulk")
	items := make([]map[string]any, bulkItems)
	for i := range items {
		items[i] = map[string]any{"payload": map[string]any{"i": i}}
	}
	var out struct {
		Results []struct {
			ID string `json:"id"`
		} `json:"results"`
		Created int `json:"created"`
	}
	start := time.Now()
	stack.do(t, http.MethodPost, "/v2/jobs/"+jobID+"/bulk-trigger", map[string]any{"items": items}, &out)
	took := time.Since(start)

	ids := map[string]bool{}
	for _, r := range out.Results {
		ids[r.ID] = true
	}
	var written int
	require.NoError(t, testEnv.DB.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM runs WHERE definition_id = $1`, jobID).Scan(&written))
	t.Logf("LOAD-018 bulk of %d items took %s (bound %s): results=%d distinct=%d created=%d rows=%d",
		bulkItems, took, bulkBound, len(out.Results), len(ids), out.Created, written)
	assert.Lessf(t, took, bulkBound, "LOAD-018: the bulk call took %s", took)
	assert.Len(t, out.Results, bulkItems)
	assert.Len(t, ids, bulkItems, "LOAD-018: the bulk call answered a run id twice")
	assert.Equal(t, bulkItems, out.Created)
	assert.Equal(t, bulkItems, written, "LOAD-018: the runs table does not hold a run for every item")
}

// TestConcurrencyCapUnderParallelTriggers is LOAD-019: parallel triggers of one job with a concurrency cap
// make one run each, no run is called twice, the endpoint never holds more calls than the cap, and every run
// completes.
func TestConcurrencyCapUnderParallelTriggers(t *testing.T) {
	stack := startP0Stack(t, map[string]string{
		"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
		"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
	})
	jobID := stack.createJobWith(t, "load-019-cap", "http", stack.Endpoint.delayedURL(capDelay),
		map[string]any{"max_concurrency": capLimit})

	runIDs := make([]string, capTriggers)
	errs := make([]error, capTriggers)
	var retried atomic.Int64
	group := tasks.New(t)
	for i := range capTriggers {
		group.Go(func() {
			var run struct {
				ID string `json:"id"`
			}
			// Database admission may refuse a trigger of the burst with 429; the caller sends it again,
			// the way a client honours Retry-After.
			for deadline := time.Now().Add(capDrain); ; time.Sleep(time.Second) {
				errs[i] = stack.doErr(http.MethodPost, "/v2/jobs/"+jobID+"/trigger", map[string]any{"payload": map[string]any{"i": i}}, &run)
				if errs[i] == nil || !strings.Contains(errs[i].Error(), "status 429") || time.Now().After(deadline) {
					break
				}
				retried.Add(1)
			}
			runIDs[i] = run.ID
		})
	}
	group.Wait()
	require.NoError(t, errors.Join(errs...))

	distinct := map[string]bool{}
	for _, id := range runIDs {
		distinct[id] = true
	}
	completed := waitRunCount(t, jobID, "completed", capTriggers, capDrain)
	var rows int
	require.NoError(t, testEnv.DB.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM runs WHERE definition_id = $1`, jobID).Scan(&rows))
	t.Logf("LOAD-019 %d parallel triggers (%d sent again after a 429), cap %d, delay %s: distinct runs=%d rows=%d completed=%d most in flight=%d duplicate calls=%d",
		capTriggers, retried.Load(), capLimit, capDelay, len(distinct), rows, completed, stack.Endpoint.mostInFlight.Load(), stack.Endpoint.duplicates.Load())
	assert.Len(t, distinct, capTriggers, "LOAD-019: two triggers answered the same run")
	assert.Equal(t, capTriggers, rows, "LOAD-019: the runs table does not hold one run per trigger")
	assert.Zero(t, stack.Endpoint.duplicates.Load(), "LOAD-019: a run was called twice")
	assert.LessOrEqual(t, stack.Endpoint.mostInFlight.Load(), int64(capLimit), "LOAD-019: the endpoint held more calls than the cap")
	assert.Equal(t, capTriggers, completed, "LOAD-019: not every run completed within %s", capDrain)
}
