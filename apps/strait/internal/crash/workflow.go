//go:build crash

package crash

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/workflowclient"
)

// WorkflowSpec is one workflow of a WorkflowApp: its slug and its code.
type WorkflowSpec struct {
	Slug string
	Code workflowclient.Workflow
	// MaxAttempts is how many calls in a row may save nothing before the run is a dead letter. The default is
	// 50, so that kills do not end a run that a test expects to complete.
	MaxAttempts int
	// TimeoutMS bounds one call. The default is 20 s.
	TimeoutMS int64
}

// WorkflowCall is one call of a run the app received, as the client read it.
type WorkflowCall struct {
	RunID          string
	Claim          int64
	CodeVersion    string
	IdempotencyKey string
	At             time.Time
}

// WorkflowApp is a customer's serve() of code-first workflows: the real client of the protocol
// (internal/workflowclient) behind an HTTP server of the test, registered at the stack's API under one code
// version. Its steps count how often they ran with StepEffect, by the idempotency key of the step, so a test can
// tell a step that ran twice from one whose effect a key stopped.
type WorkflowApp struct {
	stack       *Stack
	codeVersion string
	secret      string
	specs       []WorkflowSpec
	port        int

	mu       sync.Mutex
	server   *httptest.Server
	ids      map[string]string
	calls    []WorkflowCall
	runs     map[string]int
	effects  map[string]int
	results  map[string]string
	stopped  bool
	answered map[string]int
	// keys is the key of each step by run and name.
	keys map[string]map[string]string
}

// workflowSecret is the signing secret of every app: the test names it, so the handler has it before the
// registration answers.
const workflowSecret = "crash-harness-workflow-signing-secret-0123456789"

// How often the harness looks again for what a test waits on: the app's own state, or a row in the database.
const (
	appPollEvery = 20 * time.Millisecond
	runPollEvery = 50 * time.Millisecond
)

// StartWorkflowApp serves specs under codeVersion on a port of its own and registers them at the API. The app
// stops with the stack.
func (s *Stack) StartWorkflowApp(ctx context.Context, codeVersion string, specs ...WorkflowSpec) (*WorkflowApp, error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("workflow app: listen: %w", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		return nil, errors.Join(errors.New("workflow app: not a TCP address"), ln.Close())
	}
	a := &WorkflowApp{
		stack: s, codeVersion: codeVersion, secret: workflowSecret, specs: slices.Clone(specs), port: addr.Port,
		ids: map[string]string{}, runs: map[string]int{}, effects: map[string]int{}, results: map[string]string{},
		answered: map[string]int{}, keys: map[string]map[string]string{},
	}
	a.serve(ln)
	s.addCloser(a.Stop)
	if err := a.Register(ctx); err != nil {
		return nil, err
	}
	return a, nil
}

// URL is the address the app serves calls at.
func (a *WorkflowApp) URL() string { return "http://127.0.0.1:" + strconv.Itoa(a.port) }

// CodeVersion is the code version the app registered.
func (a *WorkflowApp) CodeVersion() string { return a.codeVersion }

// Register registers the app's workflows at the API again, as a deploy of its build does at start. It retries
// while no API process answers.
func (a *WorkflowApp) Register(ctx context.Context) error {
	body := a.registration()
	backoff := firstTriggerBackoff
	for {
		var out struct {
			Workflows []struct {
				Slug       string `json:"slug"`
				WorkflowID string `json:"workflow_id"`
			} `json:"workflows"`
		}
		status, err := a.stack.post(ctx, "/v1/workflows/register", "", body, &out)
		if err == nil && status == http.StatusOK {
			a.mu.Lock()
			for _, w := range out.Workflows {
				a.ids[w.Slug] = w.WorkflowID
			}
			a.mu.Unlock()
			return nil
		}
		if status != 0 && !retryableTrigger(status) {
			return fmt.Errorf("register workflows of %s: %w", a.codeVersion, err)
		}
		if serr := sleepCtx(ctx, backoff); serr != nil {
			return fmt.Errorf("register workflows of %s: %w (last error: %w)", a.codeVersion, serr, err)
		}
		backoff = min(backoff*2, time.Second)
	}
}

// WorkflowID is the id the API gave the workflow of slug.
func (a *WorkflowApp) WorkflowID(slug string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ids[slug]
}

// Stop kills the app as a customer's process dies: the listener and every open connection close at once, and a
// call in flight gets no answer. A step function still running goes on in the test process; its save fails.
func (a *WorkflowApp) Stop() {
	a.mu.Lock()
	srv := a.server
	a.stopped = true
	a.mu.Unlock()
	if srv != nil {
		srv.CloseClientConnections()
		srv.Close()
	}
}

// Restart starts the app again on its port with a fresh client, as a new process of the same build: it
// remembers no claim it served before.
func (a *WorkflowApp) Restart(ctx context.Context) error {
	var ln net.Listener
	err := pollFor(ctx, appPollEvery, func() bool {
		var err error
		ln, err = (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:"+strconv.Itoa(a.port))
		return err == nil
	})
	if err != nil {
		return fmt.Errorf("workflow app: listen again on %d: %w", a.port, err)
	}
	a.serve(ln)
	return nil
}

// StepEffect is what a step of the test's code does: it counts the try under the step's key, makes the
// effect once for each key, and returns the first result for the key, as an endpoint that dedupes by the
// idempotency key does. result is the result of the first try.
func (a *WorkflowApp) StepEffect(step workflowclient.StepInfo, result string) (any, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.runs[step.Key]++
	if first, ok := a.results[step.Key]; ok {
		return json.RawMessage(first), nil
	}
	a.effects[step.Key]++
	a.results[step.Key] = result
	return json.RawMessage(result), nil
}

// RunStepRuns is how often the step functions of one run ran, by step name.
func (a *WorkflowApp) RunStepRuns(runID string) map[string]int {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[string]int, len(a.keys[runID]))
	for name, key := range a.keys[runID] {
		out[name] = a.runs[key]
	}
	return out
}

// RunEffects is how often the steps of one run made their effect, by step name.
func (a *WorkflowApp) RunEffects(runID string) map[string]int {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[string]int, len(a.keys[runID]))
	for name, key := range a.keys[runID] {
		out[name] = a.effects[key]
	}
	return out
}

// StepRuns is how often a step function ran, by step key.
func (a *WorkflowApp) StepRuns() map[string]int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return maps.Clone(a.runs)
}

// Effects is how often a step made its effect, by step key: one for each key, unless the key failed to stop it.
func (a *WorkflowApp) Effects() map[string]int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return maps.Clone(a.effects)
}

// Calls is every call the app received, in order.
func (a *WorkflowApp) Calls() []WorkflowCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.calls)
}

// CallsOf is the calls of one run.
func (a *WorkflowApp) CallsOf(runID string) []WorkflowCall {
	var out []WorkflowCall
	for _, c := range a.Calls() {
		if c.RunID == runID {
			out = append(out, c)
		}
	}
	return out
}

// WaitCalls waits until the app received n calls of runID.
func (a *WorkflowApp) WaitCalls(ctx context.Context, runID string, n int) error {
	return pollFor(ctx, appPollEvery, func() bool { return len(a.CallsOf(runID)) >= n })
}

// Trigger triggers one run of the app's workflow slug, as TriggerWorkflow does.
func (a *WorkflowApp) Trigger(ctx context.Context, slug, key string, payload any) (string, error) {
	id := a.WorkflowID(slug)
	if id == "" {
		return "", fmt.Errorf("the app registered no workflow %s", slug)
	}
	return a.stack.TriggerWorkflow(ctx, id, key, payload)
}

// TriggerWorkflow triggers one run of the workflow with an idempotency key and payload, and returns its id.
// It retries with the same key across API restarts, so a lost answer makes no second run.
func (s *Stack) TriggerWorkflow(ctx context.Context, workflowID, key string, payload any) (string, error) {
	if payload == nil {
		payload = map[string]any{bodyKey: key}
	}
	body := map[string]any{"payload": payload, "idempotency_key": key}
	return retryTrigger(ctx, fmt.Sprintf("trigger workflow %s with key %s", workflowID, key), func(ctx context.Context) (string, int, error) {
		var out struct {
			ID string `json:"id"`
		}
		status, err := s.post(ctx, "/v1/workflows/"+workflowID+"/trigger", key, body, &out)
		return out.ID, status, err
	})
}

// apiURL is the address of the first process that serves the API. Its port survives restarts.
func (s *Stack) apiURL() string {
	for _, p := range s.procs {
		if p.ServesAPI() {
			return p.BaseURL()
		}
	}
	return ""
}

// WorkflowStep is one row of a run's journal, as the harness reads it.
type WorkflowStep struct {
	Name       string
	Branch     string
	Counter    int
	Kind       string
	State      string
	SavedClaim int64
	Result     string
	ResultRef  string
}

// WorkflowJournal reads the journal of a run, in step name order.
func (s *Stack) WorkflowJournal(ctx context.Context, runID string) ([]WorkflowStep, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT name, branch, counter, kind, state, saved_claim, coalesce(result::text, ''), coalesce(result_ref::text, '')
		FROM workflow_run_steps WHERE run_id = $1::uuid ORDER BY name, counter`, runID)
	if err != nil {
		return nil, fmt.Errorf("read the journal of %s: %w", runID, err)
	}
	defer rows.Close()
	var out []WorkflowStep
	for rows.Next() {
		var st WorkflowStep
		if err := rows.Scan(&st.Name, &st.Branch, &st.Counter, &st.Kind, &st.State, &st.SavedClaim, &st.Result, &st.ResultRef); err != nil {
			return nil, fmt.Errorf("read the journal of %s: %w", runID, err)
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the journal of %s: %w", runID, err)
	}
	return out, nil
}

// WorkflowRunState is the state of a workflow run and its claim number.
func (s *Stack) WorkflowRunState(ctx context.Context, runID string) (state string, claim int64, err error) {
	if err := s.DB.QueryRow(ctx, `SELECT state, ready_generation FROM runs WHERE id = $1::uuid`, runID).Scan(&state, &claim); err != nil {
		return "", 0, fmt.Errorf("read workflow run %s: %w", runID, err)
	}
	return state, claim, nil
}

// WaitWorkflowRun waits until a workflow run is in one of states, and returns the state it found.
func (s *Stack) WaitWorkflowRun(ctx context.Context, runID string, states ...string) (string, error) {
	var last string
	err := pollFor(ctx, runPollEvery, func() bool {
		state, _, err := s.WorkflowRunState(ctx, runID)
		if err != nil {
			return false
		}
		last = state
		return slices.Contains(states, state)
	})
	if err != nil {
		return last, fmt.Errorf("workflow run %s is %s, not %v: %w", runID, last, states, err)
	}
	return last, nil
}

// SleepStep is a step of a workflow that sleeps for d, named name.
func SleepStep(c *workflowclient.Context, name string, d time.Duration) error {
	if err := c.Sleep(name, d); err != nil {
		return fmt.Errorf("sleep %s: %w", name, err)
	}
	return nil
}

// EffectStep runs a step named name whose function is the app's StepEffect with the result {"step": name}.
func (a *WorkflowApp) EffectStep(c *workflowclient.Context, name string) (jsontext.Value, error) {
	return a.SlowStep(c, name, 0)
}

// SlowStep is EffectStep with a step function that takes d before its effect.
func (a *WorkflowApp) SlowStep(c *workflowclient.Context, name string, d time.Duration) (jsontext.Value, error) {
	return a.StepThen(c, name, d, nil)
}

// StepThen is SlowStep whose function calls after once its effect is made, before it returns the result: a
// test holds the code there to kill a process between the effect and its save.
func (a *WorkflowApp) StepThen(c *workflowclient.Context, name string, d time.Duration, after func(context.Context) error) (jsontext.Value, error) {
	return a.step(c, name, `{"step":"`+name+`"}`, d, after)
}

// ResultStep is EffectStep with the result given.
func (a *WorkflowApp) ResultStep(c *workflowclient.Context, name, result string) (jsontext.Value, error) {
	return a.step(c, name, result, 0, nil)
}

func (a *WorkflowApp) step(c *workflowclient.Context, name, result string, d time.Duration, after func(context.Context) error) (jsontext.Value, error) {
	run := c.RunID()
	if id, err := domain.ParseID(domain.IDPrefixRun, run); err == nil {
		run = id.String()
	}
	v, err := c.Run(name, func(ctx context.Context, step workflowclient.StepInfo) (any, error) {
		a.mu.Lock()
		if a.keys[run] == nil {
			a.keys[run] = map[string]string{}
		}
		a.keys[run][name] = step.Key
		a.mu.Unlock()
		if err := sleepCtx(ctx, d); err != nil {
			return nil, err
		}
		out, err := a.StepEffect(step, result)
		if err == nil && after != nil {
			err = after(ctx)
		}
		return out, err
	})
	if err != nil {
		return nil, fmt.Errorf("step %s: %w", name, err)
	}
	return v, nil
}

func (a *WorkflowApp) handler() http.Handler {
	workflows := make(map[string]workflowclient.Workflow, len(a.specs))
	for _, spec := range a.specs {
		workflows[spec.Slug] = spec.Code
	}
	h := workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{a.secret}, API: a.stack.apiURL(), CodeVersion: a.codeVersion, Workflows: workflows,
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var call struct {
			RunID          string `json:"run_id"`
			Claim          int64  `json:"claim"`
			CodeVersion    string `json:"code_version"`
			IdempotencyKey string `json:"idempotency_key"`
		}
		if json.Unmarshal(body, &call) == nil && call.RunID != "" {
			// A call names the run by its public id; the harness reads runs by their row id.
			if id, err := domain.ParseID(domain.IDPrefixRun, call.RunID); err == nil {
				call.RunID = id.String()
			}
			a.mu.Lock()
			a.calls = append(a.calls, WorkflowCall{
				RunID: call.RunID, Claim: call.Claim, CodeVersion: call.CodeVersion, IdempotencyKey: call.IdempotencyKey, At: time.Now(),
			})
			a.mu.Unlock()
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := &statusRecorder{ResponseWriter: w}
		h.ServeHTTP(rec, r)
		if call.RunID != "" && rec.status < http.StatusMultipleChoices {
			a.mu.Lock()
			a.answered[call.RunID]++
			a.mu.Unlock()
		}
	})
}

// statusRecorder keeps the status of the answer it writes.
type statusRecorder struct {
	http.ResponseWriter

	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	if err != nil {
		return n, fmt.Errorf("write the answer: %w", err)
	}
	return n, nil
}

func (a *WorkflowApp) serve(ln net.Listener) {
	srv := httptest.NewUnstartedServer(a.handler())
	_ = srv.Listener.Close()
	srv.Listener = ln
	srv.Start()
	a.mu.Lock()
	a.server = srv
	a.stopped = false
	a.mu.Unlock()
}

// registration is the body of the app's registration.
func (a *WorkflowApp) registration() map[string]any {
	workflows := make([]map[string]any, 0, len(a.specs))
	for _, spec := range a.specs {
		attempts := spec.MaxAttempts
		if attempts == 0 {
			attempts = 50
		}
		timeout := spec.TimeoutMS
		if timeout == 0 {
			timeout = 20_000
		}
		workflows = append(workflows, map[string]any{
			"slug": spec.Slug, "timeout_ms": timeout,
			"retry": map[string]any{"max_attempts": attempts, "max_delay_secs": 2},
		})
	}
	return map[string]any{
		"protocol": workflowclient.Version, "code_version": a.codeVersion, "url": a.URL(),
		"signing_secret": a.secret, "workflows": workflows, "sdk": map[string]any{"name": "crash", "version": "1"},
	}
}

// pollFor calls done every interval until it reports true or ctx ends.
func pollFor(ctx context.Context, interval time.Duration, done func() bool) error {
	for !done() {
		if err := sleepCtx(ctx, interval); err != nil {
			return err
		}
	}
	return nil
}

// describeWorkflowRun is the state of a run, its journal and its attempts, for a failure message.
func (s *Stack) describeWorkflowRun(ctx context.Context, runID string) string {
	var out bytes.Buffer
	state, claim, err := s.WorkflowRunState(ctx, runID)
	fmt.Fprintf(&out, "run %s: state %s claim %d err %v\n", runID, state, claim, err)
	steps, err := s.WorkflowJournal(ctx, runID)
	fmt.Fprintf(&out, "journal (err %v):\n", err)
	for _, st := range steps {
		fmt.Fprintf(&out, "  %s/%s/%d %s %s claim %d\n", st.Branch, st.Name, st.Counter, st.Kind, st.State, st.SavedClaim)
	}
	rows, err := s.DB.Query(ctx, `
		SELECT attempt_number, coalesce(outcome, ''), claim_generation, started_at, heartbeat_at
		FROM run_attempts WHERE run_id = $1::uuid ORDER BY attempt_number, started_at`, runID)
	if err != nil {
		fmt.Fprintf(&out, "attempts: %v\n", err)
		return out.String()
	}
	defer rows.Close()
	for rows.Next() {
		var n int
		var outcome string
		var gen *int64
		var started, beat *time.Time
		if err := rows.Scan(&n, &outcome, &gen, &started, &beat); err != nil {
			fmt.Fprintf(&out, "attempts: %v\n", err)
			break
		}
		fmt.Fprintf(&out, "  attempt %d outcome %q claim %v started %v beat %v\n", n, outcome, gen, started, beat)
	}
	return out.String()
}

// residentBytes is the resident memory of the process, from /proc.
func (p *Process) residentBytes() (int64, error) {
	p.mu.Lock()
	pid := 0
	if p.cmd != nil && p.cmd.Process != nil {
		pid = p.cmd.Process.Pid
	}
	p.mu.Unlock()
	if pid == 0 {
		return 0, fmt.Errorf("process %s: not running", p.Name())
	}
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, fmt.Errorf("process %s: read its status: %w", p.Name(), err)
	}
	for line := range strings.Lines(string(body)) {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			kb, err := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), "kB")), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("process %s: read VmRSS: %w", p.Name(), err)
			}
			return kb << 10, nil
		}
	}
	return 0, fmt.Errorf("process %s: no VmRSS", p.Name())
}
