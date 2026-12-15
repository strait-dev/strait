package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
)

const (
	vectorsDir   = "../../protocol/workflow/v1/testdata/vectors"
	flowSecret   = "whsec_flow_0123456789abcdef0123456789"
	flowRunToken = "token-of-the-run"
)

// op is one instruction of the code of a flow. README.md of the vectors describes each.
type op struct {
	Op          string              `json:"op"`
	Name        string              `json:"name"`
	ID          string              `json:"id"`
	Result      jsontext.Value      `json:"result"`
	ResultBytes int                 `json:"result_bytes"`
	Error       *ErrorBody          `json:"error"`
	FailTries   int                 `json:"fail_tries"`
	SleepMS     int                 `json:"sleep_ms"`
	MS          *int64              `json:"ms"`
	Until       string              `json:"until"`
	Event       string              `json:"event"`
	TimeoutMS   int64               `json:"timeout_ms"`
	Kind        string              `json:"kind"`
	Slug        string              `json:"slug"`
	Input       jsontext.Value      `json:"input"`
	FailFast    bool                `json:"fail_fast"`
	Labels      []string            `json:"labels"`
	Branches    [][]op              `json:"branches"`
	Waits       map[string]waitSpec `json:"waits"`
	Then        []op                `json:"then"`
	Else        []op                `json:"else"`
	Fails       bool                `json:"fails"`
	Value       jsontext.Value      `json:"value"`
}

type waitSpec struct {
	MS        *int64 `json:"ms"`
	Event     string `json:"event"`
	TimeoutMS int64  `json:"timeout_ms"`
}

type flowWant struct {
	Outcome    string           `json:"outcome"`
	Met        *int             `json:"met"`
	Output     *jsontext.Value  `json:"output"`
	Blocked    []stepRef        `json:"blocked"`
	Error      *ErrorBody       `json:"error"`
	Step       *stepRef         `json:"step"`
	Ran        []string         `json:"ran"`
	Saves      []jsontext.Value `json:"saves"`
	Requests   int              `json:"requests"`
	Rows       []jsontext.Value `json:"rows"`
	Uploads    int              `json:"uploads"`
	ResultRefs []string         `json:"result_refs"`
}

type stepRef struct {
	Branch  string `json:"branch"`
	Name    string `json:"name"`
	Counter int    `json:"counter"`
}

func (s stepRef) key() string { return Key(s.Branch, s.Name, s.Counter) }

type flowCase struct {
	Name   string         `json:"name"`
	Call   jsontext.Value `json:"call"`
	Strait straitScript   `json:"strait"`
	Code   []op           `json:"code"`
	Want   flowWant       `json:"want"`
}

func loadVectors(t *testing.T, name string, into any) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(vectorsDir, name))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, into), name)
}

// TestWorkflowClientFlows runs flows.json: every step type of the protocol, against a fake Strait,
// through serve() with a signed call.
func TestWorkflowClientFlows(t *testing.T) {
	t.Parallel()
	var file struct {
		Call  jsontext.Value `json:"call"`
		Cases []flowCase     `json:"cases"`
	}
	loadVectors(t, "flows.json", &file)
	require.NotEmpty(t, file.Cases)
	for _, tc := range file.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			t.Parallel()
			runFlow(t, file.Call, tc)
		})
	}
}

func runFlow(t *testing.T, base jsontext.Value, tc flowCase) {
	t.Helper()
	call := mergeCall(t, base, tc.Call)
	var parsed Call
	require.NoError(t, decode(call, &parsed))
	fake := newFakeStrait(tc.Strait, flowRunToken, parsed.Journal)
	api := httptest.NewServer(fake)
	t.Cleanup(api.Close)

	recorder := &ranRecorder{}
	handler := NewHandler(Options{
		Secrets:     []string{flowSecret},
		API:         api.URL,
		HTTPClient:  api.Client(),
		CodeVersion: "v1",
		Workflows: map[string]Workflow{"flow": func(c *Context, _ jsontext.Value) (any, error) {
			return interpret(c, tc.Code, recorder)
		}},
	})
	status, header, body := serveSigned(t, handler, parsed.RunID, call, time.Now())
	require.Equal(t, http.StatusOK, status, string(body))
	assert.Equal(t, contentTypeOutcome, header.Get("Content-Type"))

	var outcome Outcome
	require.NoError(t, decode(body, &outcome), string(body))
	want := tc.Want
	require.Equal(t, want.Outcome, outcome.Outcome, string(body))
	if want.Met != nil {
		require.NotNil(t, outcome.Met, string(body))
		assert.Equal(t, *want.Met, *outcome.Met, "met")
	}
	if want.Output != nil {
		assertJSONEqual(t, *want.Output, outcome.Output, "output")
	}
	if want.Blocked != nil {
		keys := make([]string, len(want.Blocked))
		for i, ref := range want.Blocked {
			keys[i] = ref.key()
		}
		slices.Sort(keys)
		assert.Equal(t, keys, outcome.Blocked, "blocked")
	}
	if want.Error != nil {
		require.NotNil(t, outcome.Error, string(body))
		assert.Equal(t, want.Error.Type, outcome.Error.Type, "error type")
		if want.Error.Message != "" {
			assert.Equal(t, want.Error.Message, outcome.Error.Message, "error message")
		}
	}
	if want.Step != nil {
		assert.Equal(t, want.Step.key(), outcome.Step, "step")
	}
	if want.Ran != nil {
		assert.ElementsMatch(t, want.Ran, recorder.names(), "ran")
	}
	requests, saves, uploads, badBodies := fake.snapshot()
	if want.Saves != nil {
		require.Len(t, saves, len(want.Saves), "saves")
		for i := range saves {
			assertJSONEqual(t, want.Saves[i], withoutTook(t, saves[i]), "save "+strconv.Itoa(i+1))
		}
	}
	if want.Requests > 0 {
		require.Len(t, requests, want.Requests)
		for _, request := range requests[1:] {
			assert.Equal(t, string(requests[0]), string(request), "a save is sent again with the same bytes")
		}
	}
	if want.Rows != nil {
		assertRows(t, want.Rows, fake.journalRows())
	}
	if want.Uploads > 0 {
		assert.Equal(t, want.Uploads, uploads, "uploads")
	}
	for _, name := range want.ResultRefs {
		found := false
		rows := fake.journalRows()
		for i := range rows {
			row := &rows[i]
			if row.Name == name {
				found = row.ResultRef != nil && row.Result == nil
			}
		}
		assert.True(t, found, "%s is saved as a reference", name)
	}
	assert.Zero(t, badBodies, "every save follows the rules of a request")
}

// mergeCall lays the fields of a case over the call at the top of the file.
func mergeCall(t *testing.T, base, over jsontext.Value) []byte {
	t.Helper()
	fields := map[string]jsontext.Value{}
	require.NoError(t, json.Unmarshal(base, &fields))
	if over != nil {
		extra := map[string]jsontext.Value{}
		require.NoError(t, json.Unmarshal(over, &extra))
		maps.Copy(fields, extra)
	}
	out, err := json.Marshal(fields, json.Deterministic(true))
	require.NoError(t, err)
	return out
}

// serveSigned sends a call to h as Strait does, signed with the secret of the flows.
func serveSigned(t *testing.T, h http.Handler, runID string, body []byte, now time.Time) (status int, header http.Header, answer []byte) {
	t.Helper()
	timestamp := strconv.FormatInt(now.Unix(), 10)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/strait", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/vnd.strait.workflow-call+json")
	req.Header.Set(headerRunID, runID)
	req.Header.Set(headerTimestamp, timestamp)
	req.Header.Set(headerSignature, crypto.SignRequest([]byte(flowSecret), timestamp, runID, body))
	req.Header.Set(headerRunToken, flowRunToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Header(), rec.Body.Bytes()
}

func withoutTook(t *testing.T, body []byte) jsontext.Value {
	t.Helper()
	var request map[string]any
	require.NoError(t, json.Unmarshal(body, &request))
	if steps, ok := request["steps"].([]any); ok {
		for _, step := range steps {
			if fields, ok := step.(map[string]any); ok {
				delete(fields, "took_ms")
			}
		}
	}
	out, err := json.Marshal(request)
	require.NoError(t, err)
	return out
}

func assertJSONEqual(t *testing.T, want, got jsontext.Value, what string) {
	t.Helper()
	var w, g any
	require.NoError(t, json.Unmarshal(want, &w), what)
	if got == nil {
		got = jsontext.Value("null")
	}
	require.NoError(t, json.Unmarshal(got, &g), what)
	if diff := cmp.Diff(w, g); diff != "" {
		t.Errorf("%s (-want +got):\n%s", what, diff)
	}
}

// assertRows compares the journal with the rows of a case, in any order. A row of the case names
// the fields it checks; of an error only its type.
func assertRows(t *testing.T, want []jsontext.Value, got []Row) {
	t.Helper()
	normalize := func(row *Row) string {
		fields := map[string]any{"name": row.Name, "type": row.Type, "state": row.State}
		if row.Branch != "" {
			fields["branch"] = row.Branch
		}
		if row.Counter != 0 {
			fields["counter"] = row.Counter
		}
		if row.Result != nil {
			var v any
			require.NoError(t, json.Unmarshal(row.Result, &v))
			fields["result"] = v
		}
		if row.Error != nil {
			fields["error"] = map[string]any{"type": row.Error.Type}
		}
		if row.DecidedBy != "" {
			fields["decided_by"] = row.DecidedBy
		}
		out, err := json.Marshal(fields, json.Deterministic(true))
		require.NoError(t, err)
		return string(out)
	}
	wantRows := make([]string, len(want))
	for i, raw := range want {
		var row Row
		require.NoError(t, decode(raw, &row))
		wantRows[i] = normalize(&row)
	}
	gotRows := make([]string, len(got))
	for i := range got {
		gotRows[i] = normalize(&got[i])
	}
	assert.ElementsMatch(t, wantRows, gotRows, "rows")
}

// ranRecorder lists the step functions that ran.
type ranRecorder struct {
	mu  sync.Mutex
	ran []string
}

func (r *ranRecorder) add(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ran = append(r.ran, name)
}

func (r *ranRecorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.ran...)
}

// interpret runs the code of a flow. It returns the value of the last instruction.
func interpret(c *Context, code []op, ran *ranRecorder) (any, error) {
	var last any = jsontext.Value("null")
	for i := range code {
		value, err := interpretOne(c, &code[i], ran)
		if err != nil {
			return nil, err
		}
		last = value
	}
	return last, nil
}

func interpretOne(c *Context, o *op, ran *ranRecorder) (any, error) {
	switch o.Op {
	case "run":
		return c.Run(o.Name, func(ctx context.Context, step StepInfo) (any, error) {
			ran.add(o.Name)
			if o.SleepMS > 0 {
				select {
				case <-time.After(time.Duration(o.SleepMS) * time.Millisecond):
				case <-ctx.Done():
				}
			}
			if o.Error != nil && (o.FailTries == 0 || step.Attempt <= o.FailTries) {
				return nil, &Error{Type: o.Error.Type, Message: o.Error.Message, Retry: o.Error.Retry}
			}
			if o.ResultBytes > 0 {
				return strings.Repeat("x", o.ResultBytes), nil
			}
			return o.Result, nil
		})
	case "sleep":
		return jsontext.Value("null"), c.Sleep(o.Name, time.Duration(*o.MS)*time.Millisecond)
	case "sleep_until":
		until, err := parseTime(o.Until)
		if err != nil {
			return nil, err
		}
		return jsontext.Value("null"), c.SleepUntil(o.Name, until)
	case "event":
		payload, _, err := c.WaitForEvent(o.Name, o.Event, nil, time.Duration(o.TimeoutMS)*time.Millisecond)
		return payload, err
	case "invoke":
		return c.Invoke(o.Name, Target{Kind: o.Kind, Slug: o.Slug}, o.Input, time.Duration(o.TimeoutMS)*time.Millisecond)
	case "all":
		return interpretAll(c, o, ran)
	case "race":
		branches := make([]Branch, len(o.Branches))
		for i := range o.Branches {
			code := o.Branches[i]
			branches[i] = Branch{Label: o.Labels[i], Run: func(c *Context) (any, error) { return interpret(c, code, ran) }}
		}
		label, value, err := c.Race(o.Name, branches)
		if err != nil {
			return nil, err
		}
		return map[string]any{"label": label, "value": value}, nil
	case "select":
		waits := make(map[string]Wait, len(o.Waits))
		for label, spec := range o.Waits {
			if spec.MS != nil {
				waits[label] = ForSleep(time.Duration(*spec.MS) * time.Millisecond)
			} else {
				waits[label] = ForEvent(spec.Event, nil, time.Duration(spec.TimeoutMS)*time.Millisecond)
			}
		}
		label, value, err := c.Select(o.Name, waits)
		if err != nil {
			return nil, err
		}
		return map[string]any{"label": label, "value": value}, nil
	case "patched":
		patched, err := c.Patched(o.ID)
		if err != nil {
			return nil, err
		}
		if patched {
			return interpret(c, o.Then, ran)
		}
		return interpret(c, o.Else, ran)
	case "defer":
		return jsontext.Value("null"), c.Defer(o.Name, func(context.Context, StepInfo) error {
			ran.add("cleanup:" + o.Name)
			if o.Fails {
				return errors.New("the cleanup failed")
			}
			return nil
		})
	case "return":
		return o.Value, nil
	}
	return nil, fmt.Errorf("unknown op %q", o.Op)
}

func interpretAll(c *Context, o *op, ran *ranRecorder) (any, error) {
	fns := make([]func(*Context) (any, error), len(o.Branches))
	for i := range o.Branches {
		code := o.Branches[i]
		fns[i] = func(c *Context) (any, error) { return interpret(c, code, ran) }
	}
	var opts []GroupOption
	if o.FailFast {
		opts = append(opts, FailFast())
	}
	settled, err := c.All(o.Name, Items(fns...), opts...)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, len(settled))
	for i, s := range settled {
		if s.Err != nil {
			var typed *Error
			if errors.As(s.Err, &typed) && typed.Type != "" {
				out[i] = map[string]any{"error": typed.Type}
			} else {
				out[i] = map[string]any{"error": s.Err.Error()}
			}
			continue
		}
		out[i] = map[string]any{"ok": s.Value}
	}
	return out, nil
}
