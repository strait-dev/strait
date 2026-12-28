//go:build integration

package conformance

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
	"strait/internal/workers/protocol"
)

// transcriptCase is a session script of the reference worker that a run of one of the app's jobs fits.
type transcriptCase struct {
	script, job   string
	input, output any
	// declined is a call that fails with the declared error of the app.
	declined bool
	// fast is a call that answers before the first heartbeat of the worker.
	fast bool
	// failure is the message of the first attempt, which fails with a plain error.
	failure string
	// cancel ends the run over the REST API before the server's first cancel_task.
	cancel bool
}

var transcripts = []transcriptCase{
	{script: "completed", job: "conformance-echo", input: map[string]any{"message": "transcript"}, output: map[string]any{"echo": "transcript"}, fast: true},
	{script: "non_retryable", job: "conformance-decline", input: map[string]any{"reason": "transcript"}, declined: true, fast: true},
	// The call outlives the first heartbeat, 10 s after connected, and the drain comes after it.
	{script: "drained", job: "conformance-slow", input: map[string]any{"ms": 14_000}, output: map[string]any{"slept": 14_000}},
	{script: "retried", job: "conformance-flaky", input: map[string]any{}, output: map[string]any{"attempt": 2}, failure: "conformance-flaky fails on attempt 1", fast: true},
	// The call outlives the wait of the worker before it connects again and the first heartbeat after that.
	{script: "reconnected", job: "conformance-slow", input: map[string]any{"ms": 25_000}, output: map[string]any{"slept": 25_000}},
	{script: "canceled", job: "conformance-slow", input: map[string]any{"ms": 50_000}, cancel: true},
}

// transcriptCases run a worker of the app for each transcript, alone in a project, and compare its stream with
// the session script, adapted to the app (see sdkSteps). The app cannot be told to connect again, so for the
// reconnect of a script the tap drops the worker's stream.
func transcriptCases(t *testing.T, rep *report, at caseAt, app sdkApp, server Server) {
	t.Helper()
	project := newSDKProject(t, server)
	createWorkerJobs(t, project, 60)
	scripts, err := Scripts(Sessions(), protocol.Current().Protocol)
	require.NoError(t, err)
	for _, c := range transcripts {
		i := slices.IndexFunc(scripts, func(s *Script) bool { return s.Name == c.script })
		require.GreaterOrEqual(t, i, 0, "the session %s", c.script)
		script := scripts[i]
		t.Run(at.mode+" "+"WRK-146 transcript "+script.Version.String()+" "+c.script+" with "+c.job, func(t *testing.T) {
			rep.track(t, at, "WRK-146 transcript "+script.Version.String()+" "+c.script+" with "+c.job)
			runTranscript(t, rep, app, server, project, script, c)
		})
	}
}

func runTranscript(t *testing.T, rep *report, app sdkApp, server Server, p *sdkProject, script *Script, c transcriptCase) {
	t.Helper()
	ctx := t.Context()
	steps, run := sdkSteps(script, c)
	check := newChecker(steps, bindings{"protocol_version": script.Version.String(), "queue": "default", "job_slug": c.job})
	gateway, err := startTap(ctx, server.GRPCAddr, check)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, gateway.stop(context.Background())) })

	env := appEnv{
		mode: "worker", codeVersion: "v1", port: testutil.FreePort(t),
		apiURL: server.BaseURL, apiKey: p.APIKey, workerAddr: gateway.addr,
	}
	worker := app.start(t, "worker "+c.script, env)
	rep.stated(script.Version.String())
	stepOf := func(from Side, kind string) int {
		return slices.IndexFunc(steps, func(s Step) bool { return s.From == from && s.Kind == kind })
	}
	// The app is ready once it is connected, and its credits may still be on their way. A call may cross them, but the
	// script has them in one order.
	require.NoError(t, check.wait(ctx, stepOf(SideServer, "task_assignment"), defaultStepTimeout), "the stream before the run")
	runID, err := p.triggerJob(ctx, mustJobID(t, p, c.job), c.input)
	require.NoError(t, err)

	if c.cancel {
		require.NoError(t, check.wait(ctx, stepOf(SideServer, "cancel_task"), defaultStepTimeout), "the stream before the cancel")
		var canceled map[string]any
		require.NoError(t, p.api.do(ctx, http.MethodPost, "/v2/runs/"+runID+"/cancel", map[string]any{}, &canceled))
	}
	if reconnect := stepOf(SideWorker, kindReconnect); reconnect >= 0 {
		require.NoError(t, check.wait(ctx, reconnect, defaultStepTimeout), "the stream before the drop")
		gateway.drop()
	}

	drain := stepOf(SideWorker, kindDrain)
	require.NoError(t, check.wait(ctx, drain, defaultStepTimeout), "the stream before the worker is stopped")
	assert.Equal(t, 0, worker.stop(), "the worker exits 0 after SIGTERM")
	require.NoError(t, check.wait(ctx, len(steps), defaultStepTimeout))

	runner := Runner{StepTimeout: defaultStepTimeout}
	assert.NoError(t, runner.checkState(ctx, p.api, check, "/v2/runs/"+runID, "run", run))
	workerID, _ := check.bound()["worker_id"].(string)
	assert.NoError(t, runner.checkState(ctx, p.api, check, "/v2/workers/"+workerID, "worker", script.Worker))
}

func mustJobID(t *testing.T, p *sdkProject, slug string) string {
	t.Helper()
	id, err := p.jobID(t.Context(), slug)
	require.NoError(t, err)
	return id
}

// sdkSteps adapts a session script of the reference worker to a worker of the app, and returns the steps and
// the state of the run. Every message keeps its fields and their rules, except:
//
//   - the registration names the app's four jobs, its workflows and its code version, on the queue default;
//   - after connected the worker sends credits, which the gateway of 1.0 ignores;
//   - the assignment carries the input of the case, and the result its output, or the app's declared error, which
//     ends the run failed where a plain non-retryable error ends it dead_letter;
//   - a worker stopped by SIGTERM drains first: the close of a script without a drain becomes drain,
//     drain_confirmed and close;
//   - for a call that ends before the first heartbeat, the heartbeat that has to come during the call comes
//     after the last result instead;
//   - a canceled run is canceled over the REST API, because the SDK ends a call at its timeout by itself, at the
//     moment the server would. The SDK gives a canceled call up at once: its next registration does not report
//     it, so the server does not cancel it again, and it sends no result.
func sdkSteps(script *Script, c transcriptCase) (steps []Step, run map[string]any) {
	// The fields of a message are compared as JSON reads them: numbers are float64.
	c.input, c.output = asJSON(c.input), asJSON(c.output)
	script = withoutCanceledAnswer(script, c)
	for _, s := range script.Steps {
		s.Fields = cloneFields(s.Fields)
		switch {
		case s.From == SideWorker && s.Kind == "registration":
			s.Fields["job_slugs"] = toAny(appJobs)
			s.Fields["workflows"] = "{{_}}"
			s.Fields["code_version"] = "v1"
			if c.cancel {
				delete(s.Fields, "in_flight_tasks")
			}
		case s.From == SideServer && s.Kind == "task_assignment":
			s.Fields["payload_json"] = c.input
		case s.From == SideWorker && s.Kind == "task_result" && c.declined:
			s.Fields["error_message"] = "{{error_message}}"
			s.Fields["declared_error"] = map[string]any{
				"type": "conformance_declined", "message": "{{error_message}}", "retry": false,
				"retry_after_ms": "{{_?}}", "data_json": map[string]any{"reason": "transcript"},
			}
		case s.From == SideWorker && s.Kind == "task_result" && s.Fields["status"] == "failed":
			s.Fields["error_message"] = c.failure
		case s.From == SideWorker && s.Kind == "task_result":
			s.Fields["output_json"] = c.output
		}
		if s.From == SideWorker && s.Kind == kindClose && script.next(0, SideWorker, kindDrain) < 0 {
			steps = append(steps,
				Step{From: SideWorker, Kind: kindDrain, Fields: map[string]any{"reason": "{{_?}}"}},
				Step{From: SideServer, Kind: "drain_confirmed", Fields: map[string]any{}})
		}
		steps = append(steps, s)
		if s.From == SideServer && s.Kind == "connected" {
			steps = append(steps, Step{From: SideWorker, Kind: "credits", Fields: map[string]any{"total": "{{_}}"}})
		}
	}
	if c.fast {
		beat := slices.IndexFunc(steps, func(s Step) bool { return s.Repeats && s.Kind == "heartbeat" })
		result := -1
		for i, s := range steps {
			if s.From == SideWorker && s.Kind == "task_result" {
				result = i
			}
		}
		if beat >= 0 && beat < result {
			moved := steps[beat]
			steps = slices.Insert(slices.Delete(steps, beat, beat+1), result, moved)
		}
	}
	run = cloneFields(script.Run)
	if c.declined {
		// A result with a declared error ends the run failed, not dead_letter, and the server puts the type of
		// the error before its message.
		run["status"], run["error"] = "failed", "conformance_declined: declined: transcript"
	} else if _, ok := run["result"]; ok {
		run["result"] = c.output
	}
	if c.cancel {
		run["status"], run["attempt"] = "canceled", float64(1)
	}
	return steps, run
}

// withoutCanceledAnswer returns the script of a canceled call without what follows from a handler that answers
// all the same: the second cancel_task, the result and its refusal.
func withoutCanceledAnswer(script *Script, c transcriptCase) *Script {
	if !c.cancel {
		return script
	}
	out := *script
	first := script.next(0, SideServer, "cancel_task")
	out.Steps = nil
	for i, s := range script.Steps {
		again := i > first && s.Kind == "cancel_task"
		if again || s.Kind == "task_result" || s.Kind == "error" {
			continue
		}
		out.Steps = append(out.Steps, s)
	}
	return &out
}

func asJSON(v any) any {
	raw, err := json.Marshal(v)
	if err != nil {
		panic("conformance: " + err.Error()) // Values of the suite's own cases.
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		panic("conformance: " + err.Error())
	}
	return out
}

func cloneFields(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return maps.Clone(m)
}

func toAny(list []string) []any {
	out := make([]any, len(list))
	for i, s := range list {
		out[i] = s
	}
	return out
}

// refusalQuiet is how long the suite watches for a stream after the worker of the app exited.
const refusalQuiet = 3 * time.Second

// reconnectCase is WRK-142 for the app: its worker meets a gateway that refuses each stream, first for a quota
// with retry_after_ms, then as unavailable, then because the SDK is too old. It has to wait what the quota says,
// back off with jitter, and stop at the upgrade refusal.
func reconnectCase(t *testing.T, app sdkApp) {
	t.Helper()
	refuser, err := StartRefuser(t.Context(), ReconnectRefusals()...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, refuser.Stop(context.Background())) })
	env := appEnv{
		mode: "worker", codeVersion: "v1", port: testutil.FreePort(t),
		apiURL: "http://127.0.0.1:1", apiKey: "conformance-refused-key", workerAddr: refuser.Addr,
	}
	worker := app.launch(t, "worker refused", env)
	code, err := worker.wait(time.Minute)
	require.NoError(t, err, "the worker stops after the upgrade refusal")
	assert.Equal(t, 1, code, "the app exits 1 when its worker stops on an error")
	assert.Contains(t, strings.ToLower(worker.output()), "upgrade", "the app says why it stopped")
	require.NoError(t, pause(t.Context(), refusalQuiet))
	opened := refuser.Opened()
	t.Logf("gaps between streams: %v", gaps(opened))
	assert.NoError(t, CheckReconnects(opened))
}

// drop ends the worker's newest stream as a break in the network does: the worker sees it end, and the gateway
// does not until the worker's next stream is connected.
func (t *tap) drop() {
	t.mu.Lock()
	s := t.live
	t.mu.Unlock()
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.isDown {
		s.isDown = true
		close(s.down)
	}
}
