//go:build integration

package rest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/telemetrytest"
	"strait/internal/worker"
	"strait/internal/workflows"
)

// traceRig is the API, the executor and the workflow engine on one database, with a customer whose endpoint
// keeps the trace headers of every call.
type traceRig struct {
	*bigInputAPI
	rec       *telemetrytest.Recorder
	pipelines *pipelines.PipelineEngine

	mu    sync.Mutex
	calls map[string]http.Header
	// answer is what the endpoint of a job does in a call, by job id, beside answering 200.
	answer map[string]func(http.Header)
}

func newTraceRig(t *testing.T) *traceRig {
	t.Helper()
	r := &traceRig{calls: map[string]http.Header{}, answer: map[string]func(http.Header){}}
	r.rec = telemetrytest.Install(t)
	r.bigInputAPI = newBigInputAPI(t)
	queries, ok := r.srv.store.(*store.Queries)
	require.True(t, ok)
	r.pipelines = pipelines.NewPipelineEngine(queries, r.queue, slog.Default())
	callback := pipelines.NewStepCallback(queries, r.pipelines, slog.Default())
	r.srv = NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500},
		Store:  queries, Queue: r.queue, TxPool: r.srv.txPool, Workflows: r.srv.workflows,
		PipelineEngine: r.pipelines, PipelineCallback: callback,
	})
	closeOnCleanup(t, r.srv)
	withRunControls(t, r.srv)

	t.Cleanup(func() {
		for _, entry := range r.rec.Logs() {
			if t.Failed() && entry.Level >= slog.LevelWarn {
				t.Logf("%+v", entry)
			}
		}
	})

	client := &http.Client{Transport: r}
	engine, err := workflows.NewEngine(queries, workflows.EngineConfig{RunTokenKey: testJWTSigningKey, Client: client})
	require.NoError(t, err)
	pool := worker.NewPool(4)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: r.queue, Wake: make(chan struct{}, 1), Store: r.admin, TxPool: r.db.Pool,
		PollInterval: 20 * time.Millisecond, HeartbeatInterval: time.Hour, MaxDequeueBatchSize: 1,
		AllowPrivateEndpoints: true, JWTSigningKey: testJWTSigningKey, HTTPClient: client,
		PipelineCallback: pipelines.NewStepCallback(r.admin, pipelines.NewPipelineEngine(r.admin, r.queue, slog.Default()), slog.Default()),
	})
	exec.SetWorkflowCaller(engine)
	ctx, cancel := context.WithCancel(context.Background())
	running := tasks.New(t)
	running.Go(func() { exec.Run(ctx) })
	t.Cleanup(func() {
		stop, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		assert.NoError(t, exec.Shutdown(stop))
		cancel()
		running.Wait()
		assert.NoError(t, pool.Shutdown(stop))
		exec.CloseCache()
		// The idle goroutines of the executor's pools end by themselves at their second sweep, and the package
		// checks for leaks.
		time.Sleep(2500 * time.Millisecond)
	})
	return r
}

// RoundTrip is the customer: it keeps the headers of a call, answers a job itself and sends a workflow call to serve().
func (r *traceRig) RoundTrip(req *http.Request) (*http.Response, error) {
	runID, jobID := publicid.UUID(req.Header.Get("X-Run-Id")), publicid.UUID(req.Header.Get("X-Job-Id"))
	if jobID == "" {
		runID = req.Header.Get(workflows.HeaderRunID)
	}
	r.mu.Lock()
	r.calls[runID] = req.Header.Clone()
	answer := r.answer[jobID]
	r.mu.Unlock()
	if jobID == "" {
		return http.DefaultTransport.RoundTrip(req)
	}
	if answer != nil {
		answer(req.Header)
	}
	return &http.Response{
		StatusCode: http.StatusOK, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Request: req,
		Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"ok":true}`)),
	}, nil
}

// caller is one customer request in a trace of its own.
type caller struct{ trace, parent string }

func newCaller() caller {
	trace := strings.ReplaceAll(domain.NewIDString(), "-", "")
	return caller{trace: trace, parent: "00-" + trace + "-00f067aa0ba902b7-01"}
}

func (r *traceRig) post(t *testing.T, from caller, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", r.project)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Traceparent", from.parent)
	rec := httptest.NewRecorder()
	publicidtest.Customer(r.srv).ServeHTTP(rec, req)
	require.Less(t, rec.Code, 300, rec.Body.String())
	return rec
}

func (r *traceRig) job(t *testing.T, change func(*domain.Job)) *domain.Job {
	t.Helper()
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &r.project})
	job.Slug, job.EndpointSigningSecret = "trace-"+job.ID, "a-signing-secret-of-the-trace-tests"
	if change != nil {
		change(job)
	}
	require.NoError(t, r.admin.CreateJob(t.Context(), job))
	return job
}

// eventually polls in the goroutine of the test, so a check may stop it.
func eventually(t *testing.T, done func() bool, missing func() string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			require.Fail(t, missing())
		}
	}
}

// states lists the runs that did not complete, for a failure.
func (r *traceRig) states(t *testing.T) string {
	t.Helper()
	var states string
	require.NoError(t, r.db.Pool.QueryRow(t.Context(), `
		SELECT COALESCE(string_agg(id::text || ' ' || state || ' ' || COALESCE(error, ''), ', '), 'none') FROM runs WHERE state <> 'completed'`).Scan(&states))
	return states
}

// runsOf waits until the definition has count runs and returns their ids, oldest first.
func (r *traceRig) runsOf(t *testing.T, definition string, count int) []string {
	t.Helper()
	var ids []string
	eventually(t, func() bool {
		require.NoError(t, r.db.Pool.QueryRow(t.Context(),
			`SELECT COALESCE(array_agg(id::text ORDER BY created_at, id), '{}') FROM runs WHERE definition_id = $1`, definition).Scan(&ids))
		return len(ids) >= count
	}, func() string { return fmt.Sprintf("the definition has %d of %d runs", len(ids), count) })
	require.Len(t, ids, count)
	return ids
}

// called waits for the call of a run and returns its headers.
func (r *traceRig) called(t *testing.T, header string) http.Header {
	t.Helper()
	var got http.Header
	eventually(t, func() bool {
		_, err := r.queue.ActivateDueRuns(t.Context(), 100)
		require.NoError(t, err)
		r.mu.Lock()
		defer r.mu.Unlock()
		got = r.calls[header]
		return got != nil || r.count(t, `SELECT count(*) FROM runs WHERE id::text = $1 AND state = 'dead_letter'`, header) > 0
	}, func() string { return "the run is not called; runs: " + r.states(t) })
	require.NotNil(t, got, "the run ended with no call: %s", r.states(t))
	return got
}

func (r *traceRig) ended(t *testing.T, runID string, state domain.RunStateName) {
	t.Helper()
	eventually(t, func() bool {
		return r.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = $2`, runID, state) == 1
	}, func() string { return "the run is not " + string(state) + "; runs: " + r.states(t) })
}

// oneTrace requires that the run, its call and its events are in trace, and that the parent of what the customer
// does is the span of the call.
func (r *traceRig) oneTrace(t *testing.T, trace, runID, header, callSpan string) {
	t.Helper()
	parent := r.called(t, header).Get("Traceparent")
	require.Equal(t, trace, domain.TraceID(parent), "the call is in the trace of the run")
	eventually(t, func() bool {
		for _, span := range r.rec.SpansNamed(callSpan) {
			if span.SpanContext().SpanID().String() == parent[36:52] {
				return assert.Equal(t, trace, span.SpanContext().TraceID().String())
			}
		}
		return false
	}, func() string { return "the customer's parent is not a " + callSpan + " span" })

	var events, traced int
	require.NoError(t, r.db.Pool.QueryRow(t.Context(), `
		SELECT count(*), count(*) FILTER (WHERE trace_context LIKE '00-' || $2 || '-%')
		FROM event_outbox WHERE aggregate_id = $1 AND topic <> 'job.trigger_buffered'`, runID, trace).Scan(&events, &traced))
	assert.Positive(t, events, "the run has events")
	assert.Equal(t, events, traced, "every event of the run names its trace")
}

// jobTrace requires oneTrace of a job run and its trace_id in the API.
func (r *traceRig) jobTrace(t *testing.T, trace, runID string) {
	t.Helper()
	r.oneTrace(t, trace, runID, runID, "dispatch.http")
	got := answered[domain.JobRun](t, r.internal(http.MethodGet, "/v2/runs/"+runID, r.project, ""), http.StatusOK)
	assert.Equal(t, trace, got.TraceID, "the API names the trace")
}

// linked reports whether a span of one trace links to another trace.
func (r *traceRig) linked(trace, to string) bool {
	for _, span := range r.rec.Spans() {
		if span.SpanContext().TraceID().String() != trace {
			continue
		}
		for _, link := range span.Links() {
			if link.SpanContext.TraceID().String() == to {
				return true
			}
		}
	}
	return false
}

// ownTrace returns the trace of a run no request started: that of one root span of the given name.
func (r *traceRig) ownTrace(t *testing.T, runID, root string) string {
	t.Helper()
	trace := domain.TraceID(r.called(t, runID).Get("Traceparent"))
	for _, span := range r.rec.SpansNamed(root) {
		if span.SpanContext().TraceID().String() == trace {
			assert.False(t, span.Parent().IsValid(), "%s is the root", root)
			return trace
		}
	}
	require.Fail(t, "the run starts in a "+root+" span", "trace %s", trace)
	return ""
}

// OBS-010, OBS-012 and OBS-013: whatever starts a run, its start, its call and what the customer sends back are one
// trace, and the events and the API name it.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS010_EveryWayToStartARunIsOneTrace(t *testing.T) {
	r := newTraceRig(t)
	platform := store.PlatformContext(context.Background(), store.PlatformScheduler)

	t.Run("trigger", func(t *testing.T) {
		job, from := r.job(t, nil), newCaller()
		r.post(t, from, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{}}`)
		r.jobTrace(t, from.trace, r.runsOf(t, job.ID, 1)[0])
	})

	t.Run("bulk trigger", func(t *testing.T) {
		job, from := r.job(t, nil), newCaller()
		r.post(t, from, "/v2/jobs/"+job.ID+"/bulk-trigger", `{"items":[{"payload":{"n":1}},{"payload":{"n":2}}]}`)
		for _, run := range r.runsOf(t, job.ID, 2) {
			r.jobTrace(t, from.trace, run)
		}
	})

	t.Run("a full batch", func(t *testing.T) {
		job, from := r.job(t, func(j *domain.Job) { j.BatchWindowSecs, j.BatchMaxSize = 300, 2 }), newCaller()
		first := newCaller()
		r.post(t, first, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":1},"batch_key":"k"}`)
		r.post(t, from, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":2},"batch_key":"k"}`)
		r.jobTrace(t, from.trace, r.runsOf(t, job.ID, 1)[0])
		assert.True(t, r.linked(from.trace, first.trace), "the request that filled the batch links to the earlier one")
	})

	t.Run("a batch window", func(t *testing.T) {
		job, from := r.job(t, func(j *domain.Job) { j.BatchWindowSecs, j.BatchMaxSize = 300, 10 }), newCaller()
		first := newCaller()
		r.post(t, first, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":1},"batch_key":"k"}`)
		r.post(t, from, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":2},"batch_key":"k"}`)
		_, err := r.db.Pool.Exec(t.Context(), `UPDATE batch_buffer SET created_at = created_at - interval '1 hour' WHERE job_id = $1`, job.ID)
		require.NoError(t, err)
		require.NoError(t, scheduler.NewBatchFlusher(r.admin, r.queue, time.Second).Job().RunOnce(platform))
		r.jobTrace(t, from.trace, r.runsOf(t, job.ID, 1)[0])
		assert.True(t, r.linked(from.trace, first.trace), "the run of the batch links to the earlier trigger")
	})

	t.Run("debounce", func(t *testing.T) {
		job, from := r.job(t, func(j *domain.Job) { j.DebounceWindowSecs = 300 }), newCaller()
		r.post(t, newCaller(), "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":1},"debounce_key":"k"}`)
		r.post(t, from, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":2},"debounce_key":"k"}`)
		_, err := r.db.Pool.Exec(t.Context(), `UPDATE debounce_pending SET fire_at = now() - interval '1 second' WHERE job_id = $1`, job.ID)
		require.NoError(t, err)
		require.NoError(t, scheduler.NewDebouncePoller(r.admin, r.queue, time.Second).Job().RunOnce(platform))
		r.jobTrace(t, from.trace, r.runsOf(t, job.ID, 1)[0])
	})

	t.Run("cron", func(t *testing.T) {
		jobs := []*domain.Job{
			r.job(t, func(j *domain.Job) { j.Cron = "* * * * *" }), r.job(t, func(j *domain.Job) { j.Cron = "* * * * *" }),
		}
		if now := time.Now(); now.Second() >= 50 {
			time.Sleep(time.Until(now.Truncate(time.Minute).Add(61 * time.Second)))
		}
		_, err := r.db.Pool.Exec(t.Context(), `UPDATE jobs SET updated_at = now() - interval '1 hour'`)
		require.NoError(t, err)
		_, err = r.db.Pool.Exec(t.Context(), `UPDATE schedules SET next_fire_at = date_trunc('minute', now()), pending_since = NULL`)
		require.NoError(t, err)
		_, err = scheduler.NewCronScheduler(r.admin, r.queue, r.pipelines).FireDue(platform)
		require.NoError(t, err)
		traces := map[string]bool{}
		for _, job := range jobs {
			run := r.runsOf(t, job.ID, 1)[0]
			trace := r.ownTrace(t, run, "cron.FireJob")
			r.jobTrace(t, trace, run)
			traces[trace] = true
		}
		assert.Len(t, traces, 2, "two fires of one pass are two traces")
	})

	t.Run("event", func(t *testing.T) {
		job, from := r.job(t, nil), newCaller()
		r.subscribedSource(t, r.project, "orders", jobTarget(job.ID))
		r.post(t, from, "/v2/events", `{"source":"orders","project_id":"`+r.project+`","payload":{}}`)
		r.jobTrace(t, from.trace, r.runsOf(t, job.ID, 1)[0])
	})

	t.Run("replay", func(t *testing.T) {
		job := r.job(t, nil)
		r.post(t, newCaller(), "/v2/jobs/"+job.ID+"/trigger", `{"payload":{}}`)
		first := r.runsOf(t, job.ID, 1)[0]
		r.ended(t, first, domain.RunStateCompleted)
		one, many := newCaller(), newCaller()
		r.post(t, one, "/v2/runs/"+first+"/replay", `{"from":"start"}`)
		r.jobTrace(t, one.trace, r.runsOf(t, job.ID, 2)[1])
		r.post(t, many, "/v2/runs/bulk-replay", `{"run_ids":["`+first+`"],"from":"start"}`)
		r.jobTrace(t, many.trace, r.runsOf(t, job.ID, 3)[2])
	})

	// The customer's code sends its own span, a child of the call, as an instrumented client does.
	for _, way := range []string{"spawn", "continue"} {
		t.Run(way, func(t *testing.T) {
			parent, child, from := r.job(t, nil), r.job(t, nil), newCaller()
			body, definition, count := fmt.Sprintf(`{"job_slug":%q,"project_id":%q,"payload":{}}`, child.Slug, r.project), child.ID, 1
			if way == "continue" {
				body, definition, count = `{"payload":{"next":true}}`, parent.ID, 2
			}
			var once sync.Once
			r.mu.Lock()
			r.answer[parent.ID] = func(call http.Header) {
				once.Do(func() {
					req := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
						"/v2/sdk/runs/"+call.Get("X-Run-Id")+"/"+way, strings.NewReader(body))
					req.Header.Set("Authorization", "Bearer "+call.Get(dispatch.HeaderRunToken))
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Traceparent", call.Get("Traceparent")[:36]+"1111111111111111-01")
					rec := httptest.NewRecorder()
					publicidtest.Customer(r.srv).ServeHTTP(rec, req)
					assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
				})
			}
			r.mu.Unlock()
			r.post(t, from, "/v2/jobs/"+parent.ID+"/trigger", `{"payload":{}}`)
			for _, run := range r.runsOf(t, definition, count) {
				r.jobTrace(t, from.trace, run)
			}
		})
	}

	t.Run("pipeline", func(t *testing.T) {
		job, from := r.job(t, nil), newCaller()
		rec := r.internal(http.MethodPost, "/v2/pipelines", r.project, `{"project_id":"`+r.project+`","name":"Trace","slug":"trace","steps":[
			{"step_ref":"one","job_id":"`+job.ID+`"},{"step_ref":"two","job_id":"`+job.ID+`","depends_on":["one"]}]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		run := jsonField(t, r.post(t, from, "/v2/pipelines/"+jsonField(t, rec.Body.String(), "id")+"/trigger",
			`{"project_id":"`+r.project+`"}`).Body.String(), "id")
		for _, step := range r.runsOf(t, job.ID, 2) {
			r.jobTrace(t, from.trace, step)
		}
		got := r.internal(http.MethodGet, "/v2/runs/"+run, r.project, "")
		require.Equal(t, http.StatusOK, got.Code, got.Body.String())
		assert.Equal(t, from.trace, jsonField(t, got.Body.String(), "trace_id"))
	})

	t.Run("workflow and its child", func(t *testing.T) {
		r.invokeInput = `{"n":1}`
		from := newCaller()
		run := answered[WorkflowRunResponse](t, r.post(t, from, "/v2/workflows/"+r.parent+"/trigger", `{"payload":{}}`), http.StatusCreated)
		assert.Equal(t, from.trace, run.TraceID)
		r.workflowTrace(t, from.trace, run.ID)
		r.ended(t, run.ID, domain.RunStateWaiting)

		var wait, child string
		require.NoError(t, r.db.Pool.QueryRow(t.Context(),
			`SELECT id::text, child_run_id::text FROM workflow_run_waits WHERE run_id = $1 AND kind = 'invoke'`, run.ID).Scan(&wait, &child))
		r.fireTimer(t, store.TimerWorkflowInvoke, wait)
		r.workflowTrace(t, from.trace, child)
	})
}

// workflowTrace requires oneTrace of a workflow run, whose call names it by its public id.
func (r *traceRig) workflowTrace(t *testing.T, trace, runID string) {
	t.Helper()
	public, err := domain.EncodeID(domain.IDPrefixRun, uuid.MustParse(runID))
	require.NoError(t, err)
	r.oneTrace(t, trace, runID, public, "workflow.call")
}

// OBS-011 and OBS-013: headers that are not a trace start a new one, and no later call carries their text.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS011_AnInvalidTraceHeaderReachesNoRunAndNoCall(t *testing.T) {
	r := newTraceRig(t)
	job := r.job(t, nil)
	r.post(t, caller{parent: "00-" + strings.Repeat("0", 32) + "-00f067aa0ba902b7-01"}, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{}}`)
	run := r.runsOf(t, job.ID, 1)[0]
	parent := r.called(t, run).Get("Traceparent")
	trace := domain.TraceID(parent)
	require.NotEmpty(t, trace)
	r.jobTrace(t, trace, run)
}
