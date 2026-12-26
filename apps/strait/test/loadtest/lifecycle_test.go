//go:build loadtest && integration

package loadtest

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
	"strait/internal/workflowclient"
)

// Sizes and bounds of the run lifecycle rows. Each is a setting with a small default.
var (
	// LOAD-021 and PIPE-201: pipelines created at once, runs triggered on each, and the time every run has to
	// finish in (full: the e2e volume tier large, 5,000 runs).
	lifecyclePipelines = envInt("LOADTEST_LIFECYCLE_PIPELINES", 10)
	lifecycleRuns      = envInt("LOADTEST_LIFECYCLE_RUNS", 10)
	lifecycleBound     = envDuration("LOADTEST_LIFECYCLE_BOUND", 2*time.Minute)
	// LOAD-021: runs of each pipeline whose second step fails its first call.
	lifecycleFailingRuns = envInt("LOADTEST_LIFECYCLE_FAILING_RUNS", 2)
	// LOAD-020 and PIPE-201: the page size of the run list, and the p99 one page may take.
	lifecyclePageSize  = envInt("LOADTEST_LIFECYCLE_PAGE_SIZE", 25)
	lifecyclePageBound = envDuration("LOADTEST_LIFECYCLE_PAGE_BOUND", time.Second)
	// LOAD-020: workflow runs triggered at once.
	lifecycleWorkflowRuns = envInt("LOADTEST_LIFECYCLE_WORKFLOW_RUNS", 100)
	// LOAD-022: waits opened, one key each; each key's event is sent twice at once.
	lifecycleEventKeys = envInt("LOADTEST_LIFECYCLE_EVENT_KEYS", 100)
)

// lifecycleWorkflowSecret signs the calls to the test's workflow endpoint.
const lifecycleWorkflowSecret = "loadtest-lifecycle-workflow-secret-0123456789"

// lifecycleStack is a P0 stack whose project exists, with the enqueue bucket raised so the bursts of these
// rows measure the run path and not the bucket.
func lifecycleStack(t *testing.T) *p0Stack {
	t.Helper()
	stack := startP0Stack(t, map[string]string{
		"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
		"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
	})
	ensureWritesProject(t, stack)
	return stack
}

// triggerAll sends a trigger to each path at once through doPatient and returns the run ids.
func (s *p0Stack) triggerAll(t *testing.T, paths []string, body func(i int) map[string]any, bound time.Duration) []string {
	t.Helper()
	ids := make([]string, len(paths))
	errs := make([]error, len(paths))
	group := tasks.Limit(t, 64)
	for i, path := range paths {
		group.Go(func() {
			var run struct {
				ID string `json:"id"`
			}
			errs[i] = s.doPatient(http.MethodPost, path, body(i), &run, bound)
			ids[i] = run.ID
		})
	}
	group.Wait()
	require.NoError(t, errors.Join(errs...))
	return ids
}

// doPatient is doErr that sends the request again a second after a 429 of database admission, the way a
// client honours Retry-After, until bound.
func (s *p0Stack) doPatient(method, path string, body, out any, bound time.Duration) error {
	for deadline := time.Now().Add(bound); ; time.Sleep(time.Second) {
		err := s.doErr(method, path, body, out)
		if err == nil || !isStatus(err, http.StatusTooManyRequests) || time.Now().After(deadline) {
			return err
		}
	}
}

// isStatus reports whether err is the error of an answer with status.
func isStatus(err error, status int) bool {
	return err != nil && strings.Contains(err.Error(), fmt.Sprintf("status %d", status))
}

// waitRunStates waits until every run in ids is in a final state or bound passes, and returns the count of
// each state.
func waitRunStates(t *testing.T, ids []string, bound time.Duration) map[string]int {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		states := map[string]int{}
		rows, err := testEnv.DB.Pool.Query(context.Background(),
			`SELECT state, count(*) FROM runs WHERE id = ANY($1::uuid[]) GROUP BY state`, ids)
		require.NoError(t, err)
		for rows.Next() {
			var state string
			var n int
			require.NoError(t, rows.Scan(&state, &n))
			states[state] = n
		}
		require.NoError(t, rows.Err())
		open := len(ids)
		for _, final := range []string{"completed", "failed", "dead_letter", "timed_out", "canceled", "expired"} {
			open -= states[final]
		}
		if open == 0 || time.Now().After(deadline) {
			return states
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// pageAllRuns walks the run list of target by page and returns the ids and the time of each page.
func (s *p0Stack) pageAllRuns(t *testing.T, target string) (ids []string, pages []time.Duration) {
	t.Helper()
	cursor := ""
	for range 10_000 {
		var page struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
			HasMore    bool    `json:"has_more"`
			NextCursor *string `json:"next_cursor"`
		}
		start := time.Now()
		s.do(t, http.MethodGet, fmt.Sprintf("/v2/runs?target_id=%s&limit=%d&cursor=%s",
			target, lifecyclePageSize, url.QueryEscape(cursor)), nil, &page)
		pages = append(pages, time.Since(start))
		for _, r := range page.Data {
			ids = append(ids, r.ID)
		}
		if !page.HasMore || page.NextCursor == nil {
			return ids, pages
		}
		cursor = *page.NextCursor
	}
	require.FailNow(t, "the pages of the run list never end")
	return nil, nil
}

// TestPipelineLifecycleUnderConcurrency is LOAD-021 and PIPE-201: many pipelines are created at once and
// triggered at once, every run finishes completed within the bound, steps whose first call fails are
// retried and recover, and the runs of each pipeline are listed by page, each one exactly once.
func TestPipelineLifecycleUnderConcurrency(t *testing.T) {
	stack := lifecycleStack(t)
	firstJob := stack.createJobWith(t, "load-021-first", "http", stack.Endpoint.URL+"/run", nil)
	// Each pipeline's second step has an endpoint of its own whose first lifecycleFailingRuns runs fail their
	// first call; their second attempt succeeds. Fewer failures than the circuit's threshold
	// (dispatch.DefaultCircuitFailureThreshold) keep the endpoint's circuit closed, so the retry is measured
	// and not the circuit's open time.
	flakyJobs := make([]string, lifecyclePipelines)
	for i := range flakyJobs {
		flakyJobs[i] = stack.createJobWith(t, fmt.Sprintf("load-021-flaky-%d", i), "http",
			fmt.Sprintf("%s/run?fail_first=%d&pipeline=%d", stack.Endpoint.URL, lifecycleFailingRuns, i),
			map[string]any{"max_attempts": 2, "retry_strategy": "custom", "retry_delays_secs": []int{1}})
	}

	created := time.Now()
	pipelineIDs := make([]string, lifecyclePipelines)
	errs := make([]error, lifecyclePipelines)
	group := tasks.New(t)
	for i := range lifecyclePipelines {
		group.Go(func() {
			slug := fmt.Sprintf("load-021-%d-%s", i, newID())
			var out struct {
				ID string `json:"id"`
			}
			errs[i] = stack.doErr(http.MethodPost, "/v2/pipelines", map[string]any{
				"project_id": stack.ProjectID, "slug": slug, "name": slug,
				"steps": []map[string]any{
					{"step_ref": "first", "step_type": "job", "job_id": firstJob, "depends_on": []string{}},
					{"step_ref": "flaky", "step_type": "job", "job_id": flakyJobs[i], "depends_on": []string{"first"}},
				},
			}, &out)
			pipelineIDs[i] = out.ID
		})
	}
	group.Wait()
	require.NoError(t, errors.Join(errs...))
	createTook := time.Since(created)

	paths := make([]string, 0, lifecyclePipelines*lifecycleRuns)
	for _, id := range pipelineIDs {
		for range lifecycleRuns {
			paths = append(paths, "/v2/pipelines/"+id+"/trigger")
		}
	}
	triggered := time.Now()
	runIDs := stack.triggerAll(t, paths, func(i int) map[string]any { return map[string]any{"payload": map[string]any{"i": i}} }, lifecycleBound)
	states := waitRunStates(t, runIDs, lifecycleBound)
	finishTook := time.Since(triggered)

	if states["completed"] != len(runIDs) {
		logStepStates(t, runIDs)
	}

	var retried int
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
		SELECT count(DISTINCT a.run_id) FROM run_attempts a JOIN runs r ON r.id = a.run_id
		WHERE r.definition_id = ANY($1::uuid[]) AND a.attempt_number > 1`, flakyJobs).Scan(&retried))

	var listed, wrongPages int
	var pageTimes []time.Duration
	for _, id := range pipelineIDs {
		ids, pages := stack.pageAllRuns(t, id)
		pageTimes = append(pageTimes, pages...)
		seen := map[string]bool{}
		for _, runID := range ids {
			seen[runID] = true
		}
		listed += len(seen)
		if len(seen) != len(ids) || len(seen) != lifecycleRuns {
			wrongPages++
		}
	}
	pageP99 := summarize(pageTimes).P99

	t.Logf("LOAD-021 PIPE-201 %d pipelines created in %s; %d runs finished in %s (bound %s): states=%v flaky steps retried=%d; listed %d runs in %d pages of %d, page p99=%s (bound %s)",
		lifecyclePipelines, createTook, len(runIDs), finishTook, lifecycleBound, states, retried, listed, len(pageTimes), lifecyclePageSize, pageP99, lifecyclePageBound)
	assert.Equal(t, len(runIDs), states["completed"], "LOAD-021: not every pipeline run completed within %s: %v", lifecycleBound, states)
	assert.Equal(t, lifecyclePipelines*min(lifecycleFailingRuns, lifecycleRuns), retried,
		"LOAD-021: a step whose first call failed was not retried")
	assert.Zero(t, wrongPages, "PIPE-201: a pipeline's run list by page repeated or left out a run")
	assert.Equal(t, len(runIDs), listed)
	assert.Less(t, pageP99, lifecyclePageBound, "PIPE-201: a page of the run list took too long")
	assert.True(t, stack.alive())
}

// lifecycleWorkflow is the workflow endpoint of LOAD-020: one step that fails on its first call in each run
// and succeeds on the next, then a second step.
type lifecycleWorkflow struct {
	mu     sync.Mutex
	failed map[string]bool
}

func (w *lifecycleWorkflow) flow(c *workflowclient.Context, _ jsontext.Value) (any, error) {
	run := c.RunID()
	if _, err := c.Run("flaky", func(context.Context, workflowclient.StepInfo) (any, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if !w.failed[run] {
			w.failed[run] = true
			return nil, errors.New("the first call of the step fails")
		}
		return map[string]bool{"recovered": true}, nil
	}); err != nil {
		return nil, err
	}
	if _, err := c.Run("after", func(context.Context, workflowclient.StepInfo) (any, error) {
		return map[string]bool{"after": true}, nil
	}); err != nil {
		return nil, err
	}
	return map[string]bool{"ok": true}, nil
}

// TestWorkflowLifecycleUnderConcurrency is LOAD-020: a code-first workflow is registered and triggered many
// times at once; every run completes within the bound though its first step fails once, and its runs are
// listed by page, each one exactly once.
func TestWorkflowLifecycleUnderConcurrency(t *testing.T) {
	stack := lifecycleStack(t)
	flow := &lifecycleWorkflow{failed: map[string]bool{}}
	server := httptest.NewServer(workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{lifecycleWorkflowSecret}, API: stack.URL, CodeVersion: "v1", Concurrency: 128,
		Workflows: map[string]workflowclient.Workflow{"load-020": flow.flow},
	}))
	t.Cleanup(server.Close)

	var registered struct {
		Workflows []struct {
			Slug       string `json:"slug"`
			WorkflowID string `json:"workflow_id"`
		} `json:"workflows"`
	}
	stack.do(t, http.MethodPost, "/v2/workflows/register", map[string]any{
		"protocol": workflowclient.Version, "code_version": "v1", "url": server.URL, "signing_secret": lifecycleWorkflowSecret,
		"workflows": []map[string]any{{"slug": "load-020", "timeout_ms": 20_000, "retry": map[string]any{"max_attempts": 5, "max_delay_secs": 1}}},
		"sdk":       map[string]any{"name": "loadtest", "version": "1"},
	}, &registered)
	require.Len(t, registered.Workflows, 1)
	workflowID := registered.Workflows[0].WorkflowID
	require.NotEmpty(t, workflowID)

	paths := make([]string, lifecycleWorkflowRuns)
	for i := range paths {
		paths[i] = "/v2/workflows/" + workflowID + "/trigger"
	}
	triggered := time.Now()
	runIDs := stack.triggerAll(t, paths, func(i int) map[string]any { return map[string]any{"payload": map[string]any{"i": i}} }, lifecycleBound)
	states := waitRunStates(t, runIDs, lifecycleBound)
	finishTook := time.Since(triggered)

	flow.mu.Lock()
	recovered := len(flow.failed)
	flow.mu.Unlock()
	ids, pages := stack.pageAllRuns(t, workflowID)
	seen := map[string]bool{}
	for _, id := range ids {
		seen[id] = true
	}
	pageP99 := summarize(pages).P99

	t.Logf("LOAD-020 %d workflow runs finished in %s (bound %s): states=%v first steps failed once=%d; listed %d runs (%d distinct) in %d pages of %d, page p99=%s (bound %s)",
		len(runIDs), finishTook, lifecycleBound, states, recovered, len(ids), len(seen), len(pages), lifecyclePageSize, pageP99, lifecyclePageBound)
	assert.Equal(t, len(runIDs), states["completed"], "LOAD-020: not every workflow run completed within %s: %v", lifecycleBound, states)
	assert.Equal(t, len(runIDs), recovered, "LOAD-020: a run did not reach its failing step")
	assert.Len(t, ids, len(runIDs), "LOAD-020: the run list by page repeated or left out a run")
	assert.Len(t, seen, len(runIDs))
	assert.Less(t, pageP99, lifecyclePageBound, "LOAD-020: a page of the run list took too long")
	assert.True(t, stack.alive())
}

// TestEventWaitsMatchOnce is LOAD-022: many pipeline runs wait on an event key of their own; each key's
// event is sent twice at once through the API; each wait takes exactly one event, with that key's payload,
// and every run completes.
func TestEventWaitsMatchOnce(t *testing.T) {
	stack := lifecycleStack(t)
	afterJob := stack.createHTTPJob(t, "load-022-after")
	slug := "load-022-" + newID()
	var pipeline struct {
		ID string `json:"id"`
	}
	stack.do(t, http.MethodPost, "/v2/pipelines", map[string]any{
		"project_id": stack.ProjectID, "slug": slug, "name": slug,
		"steps": []map[string]any{
			{"step_ref": "wait", "step_type": "wait_for_event", "event_key": "load-022-{{k}}", "event_timeout_secs": 300, "depends_on": []string{}},
			{"step_ref": "after", "step_type": "job", "job_id": afterJob, "depends_on": []string{"wait"}},
		},
	}, &pipeline)
	require.NotEmpty(t, pipeline.ID)

	run := newID()
	key := func(i int) string { return fmt.Sprintf("load-022-%s-%d", run, i) }
	paths := make([]string, lifecycleEventKeys)
	for i := range paths {
		paths[i] = "/v2/pipelines/" + pipeline.ID + "/trigger"
	}
	runIDs := stack.triggerAll(t, paths, func(i int) map[string]any {
		return map[string]any{"payload": map[string]any{"k": fmt.Sprintf("%s-%d", run, i)}}
	}, lifecycleBound)

	// Every wait is open before its events are sent.
	deadline := time.Now().Add(lifecycleBound)
	for {
		var open int
		require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM run_waits WHERE event_key LIKE $1 AND status = 'waiting'`, "load-022-"+run+"-%").Scan(&open))
		if open == lifecycleEventKeys {
			break
		}
		require.Truef(t, time.Now().Before(deadline), "LOAD-022: %d of %d waits opened within %s", open, lifecycleEventKeys, lifecycleBound)
		time.Sleep(250 * time.Millisecond)
	}

	errs := make([]error, 2*lifecycleEventKeys)
	group := tasks.Limit(t, 64)
	for i := range 2 * lifecycleEventKeys {
		group.Go(func() {
			k := key(i / 2)
			errs[i] = stack.doPatient(http.MethodPost, "/v2/events", map[string]any{"key": k, "payload": map[string]any{"key": k}}, nil, lifecycleBound)
		})
	}
	group.Wait()
	sendErrs := 0
	for _, err := range errs {
		if err != nil {
			sendErrs++
			t.Logf("LOAD-022 send: %v", err)
		}
	}
	states := waitRunStates(t, runIDs, lifecycleBound)

	rows, err := testEnv.DB.Pool.Query(context.Background(),
		`SELECT event_key, status, response_payload->>'key' FROM run_waits WHERE event_key LIKE $1`, "load-022-"+run+"-%")
	require.NoError(t, err)
	perKey := map[string]int{}
	wrongPayload := 0
	notReceived := 0
	for rows.Next() {
		var k, status string
		var got *string
		require.NoError(t, rows.Scan(&k, &status, &got))
		perKey[k]++
		if status != "received" {
			notReceived++
		}
		if got == nil || *got != k {
			wrongPayload++
		}
	}
	require.NoError(t, rows.Err())
	matchedTwice := 0
	for _, n := range perKey {
		if n != 1 {
			matchedTwice++
		}
	}
	t.Logf("LOAD-022 %d keys, each event sent twice at once: send errors=%d waits=%d not received=%d wrong payload=%d keys with more than one wait=%d runs=%v",
		lifecycleEventKeys, sendErrs, len(perKey), notReceived, wrongPayload, matchedTwice, states)
	assert.Zero(t, sendErrs, "LOAD-022: a send of an event was refused")
	assert.Len(t, perKey, lifecycleEventKeys)
	assert.Zero(t, notReceived, "LOAD-022: a wait did not take its event")
	assert.Zero(t, wrongPayload, "LOAD-022: a wait took the payload of another key")
	assert.Zero(t, matchedTwice)
	assert.Equal(t, lifecycleEventKeys, states["completed"], "LOAD-022: not every waiting run completed: %v", states)
	var afterRuns int
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM runs WHERE definition_id = $1`, afterJob).Scan(&afterRuns))
	assert.Equal(t, lifecycleEventKeys, afterRuns, "LOAD-022: a second event started the step after the wait again")
}

// logStepStates logs the steps of the pipeline runs in ids by step, status and the state of the run each one
// started, so a run that did not finish says which step held it.
func logStepStates(t *testing.T, ids []string) {
	t.Helper()
	rows, err := testEnv.DB.Pool.Query(context.Background(), `
		SELECT s.step_ref, s.status, coalesce(r.state, ''), coalesce(r.failure_reason, ''), s.attempt, count(*)
		FROM pipeline_step_runs s LEFT JOIN runs r ON r.id = s.job_run_id
		WHERE s.pipeline_run_id = ANY($1::uuid[])
		GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2`, ids)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var step, status, state, reason string
		var attempt, n int
		require.NoError(t, rows.Scan(&step, &status, &state, &reason, &attempt, &n))
		t.Logf("step %s: status=%s step attempt=%d run state=%q reason=%q count=%d", step, status, attempt, state, reason, n)
	}
	require.NoError(t, rows.Err())
}
