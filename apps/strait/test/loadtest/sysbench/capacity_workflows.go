package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/workflowclient"
)

// workflowSecret signs the calls to the area's endpoint.
const workflowSecret = "sysbench-workflow-signing-secret-0123456789"

// workflowShape is the code of the workflow an area runs: steps run steps, then, when nap is set, a sleep of nap
// and one more step.
type workflowShape struct {
	steps int
	nap   time.Duration
}

// saves is the journal rows of one run.
func (s workflowShape) saves() int {
	if s.nap > 0 {
		return s.steps + 2
	}
	return s.steps
}

// workflowsArea is area 13: code-first workflow runs triggered at a rising rate. Each run is two calls: the first
// saves ten steps and a sleep of one second, the second, after the timer wakes the run, saves one more step. The
// area reads the section 7 targets of P5: trigger to first call, wake to next call and the database work of one
// run. A binary without workflows cannot run it.
func workflowsArea() area {
	return workflowArea("13-workflows", "Code-first workflow runs: 10 steps, a 1 s sleep, 1 step",
		workflowShape{steps: 10, nap: time.Second}, []float64{25, 50, 75, 100, 150, 200, 300, 400})
}

// workflowSavesArea is area 13 with runs of 50 steps in one call and no sleep: it reads how many steps a second
// the server saves, and the database work of one saved step, with little else around them.
func workflowSavesArea() area {
	return workflowArea("13-workflow-saves", "Code-first workflow runs: 50 steps in one call",
		workflowShape{steps: 50}, []float64{10, 20, 30, 40, 60, 80, 120, 160, 200})
}

// workflowStartsArea is area 13 with runs of one step: it reads trigger to first call at the rates of the
// section 7 target, where the work after the first call is small.
func workflowStartsArea() area {
	return workflowArea("13-workflow-starts", "Code-first workflow runs: 1 step",
		workflowShape{steps: 1}, []float64{50, 100, 200, 300, 400, 600, 800})
}

func workflowArea(name, title string, shape workflowShape, steps []float64) area {
	return area{
		Name: name, Title: title, Unit: "runs/s", Kind: kindRate, Steps: steps, Warmup: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			app, err := startWorkflowEndpoint(ctx, c.e, shape)
			if err != nil {
				return nil, err
			}
			c.cleanup = append(c.cleanup, app.close)
			id, err := app.register(ctx, c.e, project)
			if err != nil {
				return nil, err
			}
			c.e.client.spreadAddresses(false)
			return c.workflowLoad(target{Project: project, Path: "/v1/workflows/" + id + "/trigger"}, app), nil
		},
	}
}

// workflowEndpoint serves the area's workflow with the Go client and records when each run was called first, when
// it went to sleep and when it woke.
type workflowEndpoint struct {
	server *httptest.Server
	shape  workflowShape

	mu     sync.Mutex
	first  map[string]time.Time
	napped map[string]time.Time
	woke   map[string]time.Time
	// saves is how long each save of a step took, from the end of its step function to its answer.
	saves []time.Duration
}

// startWorkflowEndpoint listens on the host of the customer endpoint, so the server reaches it as it reaches that.
func startWorkflowEndpoint(ctx context.Context, e *env, shape workflowShape) (*workflowEndpoint, error) {
	u, err := url.Parse(e.endpoint.url(0, "workflow"))
	if err != nil {
		return nil, fmt.Errorf("workflow endpoint: %w", err)
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", net.JoinHostPort(u.Hostname(), "0"))
	if err != nil {
		return nil, fmt.Errorf("workflow endpoint: listen: %w", err)
	}
	w := &workflowEndpoint{shape: shape, first: map[string]time.Time{}, napped: map[string]time.Time{}, woke: map[string]time.Time{}}
	h := workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{workflowSecret}, API: e.server.apiURL(0), CodeVersion: "v1", Concurrency: 512,
		Workflows: map[string]workflowclient.Workflow{"bench": w.flow},
	})
	w.server = httptest.NewUnstartedServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		at := time.Now()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			rw.WriteHeader(http.StatusBadRequest)
			return
		}
		var call struct {
			RunID string `json:"run_id"`
		}
		if json.Unmarshal(body, &call) == nil && call.RunID != "" {
			w.once(w.first, rowID(call.RunID), at)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		h.ServeHTTP(rw, r)
	}))
	_ = w.server.Listener.Close()
	w.server.Listener = ln
	w.server.Start()
	return w, nil
}

func (w *workflowEndpoint) close() { w.server.Close() }

// rowID is the id of a run in the database: a call names the run by its public id.
func rowID(run string) string {
	if id, err := domain.ParseID(domain.IDPrefixRun, run); err == nil {
		return id.String()
	}
	return run
}

// once records at under run in m, unless the run has a time there already.
func (w *workflowEndpoint) once(m map[string]time.Time, run string, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := m[run]; !ok {
		m[run] = at
	}
}

func (w *workflowEndpoint) flow(c *workflowclient.Context, _ jsontext.Value) (any, error) {
	run := rowID(c.RunID())
	for i := range w.shape.steps {
		var ran time.Time
		if _, err := c.Run("s"+strconv.Itoa(i), func(context.Context, workflowclient.StepInfo) (any, error) {
			ran = time.Now()
			return map[string]int{"i": i}, nil
		}); err != nil {
			return nil, err
		}
		if !ran.IsZero() {
			w.mu.Lock()
			w.saves = append(w.saves, time.Since(ran))
			w.mu.Unlock()
		}
	}
	if w.shape.nap <= 0 {
		return map[string]bool{"ok": true}, nil
	}
	// The sleep is due nap after its save, which follows this mark: the wake measured from it is an upper bound by
	// the time of that one save.
	w.once(w.napped, run, time.Now())
	if err := c.Sleep("nap", w.shape.nap); err != nil {
		return nil, err
	}
	w.once(w.woke, run, time.Now())
	if _, err := c.Run("after", func(context.Context, workflowclient.StepInfo) (any, error) {
		return map[string]bool{"after": true}, nil
	}); err != nil {
		return nil, err
	}
	return map[string]bool{"ok": true}, nil
}

// register registers the workflow in project and returns its id.
func (w *workflowEndpoint) register(ctx context.Context, e *env, project string) (string, error) {
	body := map[string]any{
		"protocol": workflowclient.Version, "code_version": "v1", "url": w.server.URL, "signing_secret": workflowSecret,
		"workflows": []map[string]any{{
			"slug": "bench", "timeout_ms": 20_000, "retry": map[string]any{"max_attempts": 5, "max_delay_secs": 2},
		}},
		"sdk": map[string]any{"name": "sysbench", "version": "1"},
	}
	var out struct {
		Workflows []struct {
			Slug       string `json:"slug"`
			WorkflowID string `json:"workflow_id"`
		} `json:"workflows"`
	}
	if _, err := e.client.doSetup(ctx, http.MethodPost, "/v1/workflows/register", project, body, &out); err != nil {
		return "", fmt.Errorf("register the workflow: %w", err)
	}
	for _, wf := range out.Workflows {
		if wf.Slug == "bench" && wf.WorkflowID != "" {
			return wf.WorkflowID, nil
		}
	}
	return "", errors.New("register the workflow: no id in the answer")
}

func (w *workflowEndpoint) waitStarted(ctx context.Context, runs []string, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for {
		n := w.count(w.first, runs)
		if n >= len(runs) || time.Now().After(deadline) || ctx.Err() != nil {
			return n
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (w *workflowEndpoint) count(m map[string]time.Time, runs []string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, run := range runs {
		if _, ok := m[rowID(run)]; ok {
			n++
		}
	}
	return n
}

// takeSaves returns the save times recorded since the last call.
func (w *workflowEndpoint) takeSaves() []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := w.saves
	w.saves = nil
	return out
}

// times reads the first call, the sleep and the wake of run.
func (w *workflowEndpoint) times(run string) (first, napped, woke time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	run = rowID(run)
	return w.first[run], w.napped[run], w.woke[run]
}

// workflowLoad offers the workflow's triggers at the step's rate and waits for the runs to complete.
func (c *cell) workflowLoad(t target, app *workflowEndpoint) stepFunc {
	e := c.e
	return func(ctx context.Context, load float64, hold time.Duration) (stepOut, error) {
		var s stepOut
		base, err := e.counts(ctx)
		if err != nil {
			return s, err
		}
		end, err := c.window(ctx)
		if err != nil {
			return s, err
		}
		app.takeSaves()
		out := e.attack([]target{t}, int(load), hold, "cap")
		s.applyCodes(out.Codes, out.Requests)
		s.Accepted = len(out.Samples)
		s.Units = len(out.Samples)
		wait := stepDrain + app.shape.nap + time.Duration(len(out.Samples)/500)*time.Second
		app.waitStarted(ctx, runIDs(out.Samples), wait)
		final, err := e.waitFinished(ctx, base.Finished+len(out.Samples), wait)
		if err != nil {
			return s, err
		}
		var starts, wakes []time.Duration
		missing := 0
		for _, sm := range out.Samples {
			first, napped, woke := app.times(sm.RunID)
			if first.IsZero() {
				missing++
				continue
			}
			starts = append(starts, first.Sub(sm.SentAt))
			if !napped.IsZero() && !woke.IsZero() {
				wakes = append(wakes, max(woke.Sub(napped.Add(app.shape.nap)), 0))
			}
		}
		s.lat("start", starts)
		s.lat("save", app.takeSaves())
		if app.shape.nap > 0 {
			s.lat("wake", wakes)
		}
		s.val("never_started", float64(missing))
		s.val("trigger_api_p99_ms", out.API.P99)
		s.Completed = final.Completed - base.Completed
		s.Unfinished = max(s.Accepted-s.Completed, 0)
		if !final.LastDone.IsZero() {
			s.UnitsPerSec = rate(s.Completed, final.LastDone.Sub(out.Started))
			s.DrainSecs = max(final.LastDone.Sub(out.Ended).Seconds(), 0)
			s.val("steps_saved_per_sec", s.UnitsPerSec*float64(app.shape.saves()))
		}
		s.Cost = end(s.Accepted)
		s.val("statements_per_saved_step", s.Cost.Statements/float64(app.shape.saves()))
		s.val("commits_per_saved_step", s.Cost.Commits/float64(app.shape.saves()))
		return s, nil
	}
}
