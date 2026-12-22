//go:build integration

package conformance

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
	"strait/internal/workers/protocol"
)

var (
	sdkAppDir  = flag.String("app-dir", os.Getenv("STRAIT_SDK_APP_DIR"), "directory of the SDK's conformance app, with the SDK installed")
	sdkAppCmd  = flag.String("app-cmd", cmp.Or(os.Getenv("STRAIT_SDK_APP_CMD"), "bun main.ts"), "command that starts the app in -app-dir; the suite adds start or register")
	sdkTarball = flag.String("sdk-tarball", os.Getenv("STRAIT_SDK_TARBALL"), "tarball of the SDK, installed into the app with its pack.sh before the cases")
	sdkName    = flag.String("sdk", cmp.Or(os.Getenv("STRAIT_SDK_NAME"), "@strait/ts"), "name of the SDK under test")
	sdkVersion = flag.String("sdk-version", os.Getenv("STRAIT_SDK_VERSION"), "version of the SDK under test")
	sdkResult  = flag.String("result", os.Getenv("STRAIT_SDK_RESULT"), "file to write the result to")
	sdkCommit  = flag.String("strait-commit", os.Getenv("STRAIT_COMMIT"), "commit of strait under test, for the result; git rev-parse HEAD when unset")
)

const (
	// twoReleases is the release list of the build that speaks a protocol after the current one.
	twoReleases = `{"protocol": ["1.0", "1.1"], "sdks": []}`
	// workflowProtocol is the one version of the workflow protocol the server accepts (Q4 of P8).
	workflowProtocol = "1.0"
	flowPatience     = 2 * time.Minute
)

// TestSDK runs the conformance app of an SDK against the real binary: SDK-153, SDK-154, WRK-025, WRK-142 and
// WRK-146. It is skipped unless -app-dir names the app.
//
//nolint:paralleltest // the cases run one at a time: each starts the server and processes of one app install.
func TestSDK(t *testing.T) {
	if *sdkAppDir == "" {
		t.Skip("no SDK under test: pass -app-dir, see README.md")
	}
	dir, err := filepath.Abs(*sdkAppDir)
	require.NoError(t, err)
	app := sdkApp{dir: dir, command: strings.Fields(*sdkAppCmd)}
	require.NotEmpty(t, app.command, "-app-cmd is empty")
	if *sdkTarball != "" {
		app.install(t, *sdkTarball)
	}
	rep := newReport()
	t.Cleanup(func() { rep.write(t) })

	binary := buildServer(t, "")
	for _, deployment := range []string{"one process", "an api, an engine and a gateway"} {
		t.Run("SDK-153 release 1.0 with "+deployment, func(t *testing.T) {
			server := startServer(t, binary, deployments[deployment]...)
			at := caseAt{release: "1.0", deployment: deployment}
			at.mode = "serve"
			serveCases(t, rep, at, app, server)
			at.mode = "worker"
			workerCases(t, rep, at, app, server, false)
		})
	}
	t.Run("SDK-154 WRK-025 a server of 1.1 with one process", func(t *testing.T) {
		server := startServer(t, buildServer(t, twoReleases), "all")
		at := caseAt{release: "1.0 and 1.1", deployment: "one process", mode: "worker"}
		workerCases(t, rep, at, app, server, true)
	})
	t.Run("WRK-142 reconnects after refusals", func(t *testing.T) {
		at := caseAt{release: "none", deployment: "refusing gateway", mode: "worker"}
		t.Run(at.mode+" "+"reconnect backoff", func(t *testing.T) {
			rep.track(t, at, "reconnect backoff")
			reconnectCase(t, app)
		})
	})
}

// install runs the app's pack.sh with the tarball, which installs it into the app.
func (a sdkApp) install(t *testing.T, tarball string) {
	t.Helper()
	path, err := filepath.Abs(tarball)
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), "sh", "pack.sh")
	cmd.Dir, cmd.Env = a.dir, append(os.Environ(), "STRAIT_TS_TARBALL="+path)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "install the SDK: %s", out)
}

// flavors are the two workflows of the flow, the Promise API and the Effect API, by the flavor they report.
var flavors = []struct{ slug, flavor string }{
	{"conformance-flow", "promise"},
	{"conformance-flow-effect", "effect"},
}

// serveCases are the cases of serve(): the app answers calls of the server on its own HTTP address.
func serveCases(t *testing.T, rep *report, at caseAt, app sdkApp, server Server) {
	t.Helper()
	project := newSDKProject(t, server)
	v1 := appEnv{mode: "serve", codeVersion: "v1", port: testutil.FreePort(t), apiURL: server.BaseURL, apiKey: project.APIKey}
	app.start(t, at.mode+" v1", v1)
	app.register(t, v1)
	jobs := jobIDs(t, project)
	limitSlowJob(t, project, jobs["conformance-slow"])

	for _, f := range flavors {
		t.Run(at.mode+" "+"flow on v1 "+f.flavor+": run, sleep, event, invokes, step.all, cleanup", func(t *testing.T) {
			rep.track(t, at, "flow on v1 "+f.flavor+": run, sleep, event, invokes, step.all, cleanup")
			runID := runFlow(t, project, f.slug, orderID(f.flavor))
			assertFlow(t, project, runID, f.flavor, "v1", "v1")
		})
	}
	jobCases(t, rep, at, project, jobs)

	v2 := v1
	v2.codeVersion, v2.port = "v2", testutil.FreePort(t)
	versionCases(t, rep, at, project, "after v2 is registered", func() {
		app.start(t, at.mode+" v2", v2)
		app.register(t, v2)
	})
	for _, f := range flavors {
		t.Run(at.mode+" "+"crash after charge "+f.flavor+": the app exits, a new process ends the run, each step ran once", func(t *testing.T) {
			rep.track(t, at, "crash after charge "+f.flavor+": the app exits, a new process ends the run, each step ran once")
			crashed := v2
			crashed.port, crashed.crashAfter = testutil.FreePort(t), "charge"
			crashCase(t, project, crashed, f.slug, f.flavor, func(name string, env appEnv) *appProcess {
				process := app.start(t, at.mode+" "+name, env)
				app.register(t, env)
				return process
			})
		})
	}
}

// workerCases are the cases of the worker: the app connects to the gateway through the recording proxy of the
// suite. With upgrade, the server speaks a protocol after the SDK's, and has to tell it to upgrade.
func workerCases(t *testing.T, rep *report, at caseAt, app sdkApp, server Server, upgrade bool) {
	t.Helper()
	project := newSDKProject(t, server)
	jobs := createWorkerJobs(t, project, 2)
	v1 := appEnv{mode: "worker", codeVersion: "v1", port: testutil.FreePort(t), apiURL: server.BaseURL, apiKey: project.APIKey}
	first := startWorker(t, app, at.mode+" v1", v1, server)

	t.Run(at.mode+" "+"connect: the gateway takes the registration"+map[bool]string{true: " and sends the upgrade notice"}[upgrade], func(t *testing.T) {
		rep.track(t, at, "connect: the gateway takes the registration"+map[bool]string{true: " and sends the upgrade notice"}[upgrade])
		connected := first.connected(t)
		notice, _ := connected.Fields["upgrade_notice"].(string)
		if upgrade {
			assert.NotEmpty(t, notice, "a worker of the previous protocol is told to upgrade")
			assert.NotEmpty(t, first.process.lines(`"message":"worker notice"`), "the SDK reports the upgrade notice")
		} else {
			assert.Empty(t, notice)
		}
		newest := protocol.Current().Protocol.Newest().String()
		if upgrade {
			newest = "1.1"
		}
		assert.Equal(t, newest, connected.Fields["protocol_version"], "the version of the server")
	})
	for _, f := range flavors {
		t.Run(at.mode+" "+"flow on v1 "+f.flavor+": run, sleep, event, invokes, step.all, cleanup", func(t *testing.T) {
			rep.track(t, at, "flow on v1 "+f.flavor+": run, sleep, event, invokes, step.all, cleanup")
			runID := runFlow(t, project, f.slug, orderID(f.flavor))
			assertFlow(t, project, runID, f.flavor, "v1", "v1")
		})
	}
	jobCases(t, rep, at, project, jobs)

	v2 := v1
	v2.codeVersion, v2.port = "v2", testutil.FreePort(t)
	var second *workerProcess
	versionCases(t, rep, at, project, "after v2 connects", func() {
		second = startWorker(t, app, at.mode+" v2", v2, server)
	})
	if second != nil {
		// The crash cases run on v2 alone.
		assert.Equal(t, 0, second.process.stop(), "the v2 worker exits 0 on SIGTERM")
	}
	for _, f := range flavors {
		t.Run(at.mode+" "+"crash after charge "+f.flavor+": the worker exits, a new process ends the run, each step ran once", func(t *testing.T) {
			rep.track(t, at, "crash after charge "+f.flavor+": the worker exits, a new process ends the run, each step ran once")
			crashed := v2
			crashed.port, crashed.crashAfter = testutil.FreePort(t), "charge"
			crashCase(t, project, crashed, f.slug, f.flavor, func(name string, env appEnv) *appProcess {
				w := startWorker(t, app, at.mode+" "+name, env, server)
				t.Cleanup(func() { assert.NoError(t, w.check.divergence(), "the state table on the stream of %s", name) })
				return w.process
			})
		})
	}
	t.Run(at.mode+" "+"state table: every message of every stream is one the protocol allows there", func(t *testing.T) {
		rep.track(t, at, "state table: every message of every stream is one the protocol allows there")
		for _, w := range []*workerProcess{first, second} {
			if w != nil {
				assert.NoError(t, w.check.divergence(), w.process.name)
			}
		}
	})
	assert.Equal(t, 0, first.process.stop(), "the v1 worker exits 0 on SIGTERM")

	transcriptCases(t, rep, at, app, server)
}

// versionCases start a run of each flavor on v1 and hold it at its event wait, bring v2 up with deploy, and
// check that each run of v1 ends on v1 and that a run started after takes the v2 way at the patched step. The
// processes belong to t, so that they outlive the cases.
func versionCases(t *testing.T, rep *report, at caseAt, p *sdkProject, after string, deploy func()) {
	t.Helper()
	ctx := t.Context()
	old, held := map[string][2]string{}, map[string]error{}
	for _, f := range flavors {
		order := orderID(f.flavor)
		runID := startFlow(t, p, f.slug, order)
		held[f.flavor] = p.awaitWait(ctx, runID, shippedKey(order))
		old[f.flavor] = [2]string{runID, order}
	}
	deploy()
	for _, f := range flavors {
		t.Run(at.mode+" "+"versions "+f.flavor+": a run of v1 ends on v1 "+after+", a new run takes v2", func(t *testing.T) {
			rep.track(t, at, "versions "+f.flavor+": a run of v1 ends on v1 "+after+", a new run takes v2")
			require.NoError(t, held[f.flavor], "the run of v1 waits for its event")
			fresh := orderID(f.flavor)
			freshRun := startFlow(t, p, f.slug, fresh)
			finishFlow(t, p, old[f.flavor][0], old[f.flavor][1])
			finishFlow(t, p, freshRun, fresh)
			assertFlow(t, p, old[f.flavor][0], f.flavor, "v1", "v1")
			assertFlow(t, p, freshRun, f.flavor, "v2", "v2")
		})
	}
}

// workerProcess is a worker of the app behind a recording proxy of its own.
type workerProcess struct {
	process *appProcess
	check   *checker
}

func startWorker(t *testing.T, app sdkApp, name string, env appEnv, server Server) *workerProcess {
	t.Helper()
	check := newRecorder()
	gateway, err := startTap(t.Context(), server.GRPCAddr, check)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, gateway.stop(context.Background())) })
	env.workerAddr = gateway.addr
	t.Cleanup(func() {
		if t.Failed() {
			for _, s := range check.taken() {
				fields, _ := json.Marshal(s.Fields)
				t.Logf("%s stream: %s %.600s", name, s, fields)
			}
		}
	})
	return &workerProcess{process: app.start(t, name, env), check: check}
}

// connected returns the server's connected message of the first stream.
func (w *workerProcess) connected(t *testing.T) Step {
	t.Helper()
	for _, s := range w.check.taken() {
		if s.From == SideServer && s.Kind == "connected" {
			return s
		}
	}
	require.Fail(t, "the worker got no connected", "messages: %v", w.check.messages())
	return Step{}
}

// runFlow starts a run of the flow and ends it: it sends the event once the run waits for it.
func runFlow(t *testing.T, p *sdkProject, slug, order string) string {
	t.Helper()
	runID := startFlow(t, p, slug, order)
	finishFlow(t, p, runID, order)
	return runID
}

func startFlow(t *testing.T, p *sdkProject, slug, order string) string {
	t.Helper()
	ctx := t.Context()
	workflowID, err := p.workflowID(ctx, slug)
	require.NoError(t, err)
	runID, err := p.triggerWorkflow(ctx, workflowID, map[string]any{"orderId": order, "sleep": "300ms", "eventTimeout": "2m"})
	require.NoError(t, err)
	return runID
}

// finishFlow sends the event of the run once it waits, and waits for the run to complete.
func finishFlow(t *testing.T, p *sdkProject, runID, order string) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, p.awaitWait(ctx, runID, shippedKey(order)))
	require.NoError(t, p.sendEvent(ctx, shippedKey(order), map[string]any{"carrier": "conformance"}))
	_, err := p.awaitRun(ctx, runID, flowPatience, "completed")
	require.NoError(t, err)
}

func shippedKey(order string) string { return "conformance.shipped:" + order }

func orderID(flavor string) string {
	return "ord_" + flavor + "_" + strings.ToLower(strings.ReplaceAll(time.Now().Format("150405.000000"), ".", ""))
}

// assertFlow checks a completed run of the flow: its output, its journal with the cleanup that follows the
// run, and the runs it invoked.
func assertFlow(t *testing.T, p *sdkProject, runID, flavor, ship, codeVersion string) {
	t.Helper()
	ctx := t.Context()
	run, err := p.run(ctx, runID)
	require.NoError(t, err)
	order, _ := run["payload"].(map[string]any)["orderId"].(string)
	want := map[string]any{
		"flavor": flavor, "orderId": order,
		"charge":  map[string]any{"charged": order},
		"shipped": map[string]any{"carrier": "conformance"},
		"child":   map[string]any{"child": order},
		"job":     map[string]any{"echo": order},
		"checks":  map[string]any{"caught": "conformance_declined", "data": map[string]any{"reason": "conformance"}},
		"ship":    ship, "codeVersion": codeVersion,
	}
	assertJSON(t, want, run["result"], "the output of the run")
	assert.Equal(t, "completed", run["status"])

	wantRows := []string{
		"defer release completed",
		`run charge completed {"charged":"` + order + `"}`,
		"sleep cool-off completed",
		`wait_for_event shipped completed {"carrier":"conformance"}`,
		`invoke child completed {"child":"` + order + `"}`,
		`invoke job completed {"echo":"` + order + `"}`,
		`run ok [checks:0:ok] completed {"ok":true}`,
		`run decline [checks:0:declined] failed conformance_declined retry=false data={"reason":"conformance"}`,
	}
	if ship == "v1" {
		wantRows = append(wantRows, `run ship completed {"path":"v1"}`)
	} else {
		wantRows = append(wantRows, "patched v2-shipping completed", `run ship-v2 completed {"path":"v2"}`)
	}
	slices.Sort(wantRows)
	rows, err := p.journal(ctx, runID)
	require.NoError(t, err)
	assert.Equal(t, wantRows, rowLines(rows), "the journal of %s", runID)

	for _, row := range rows {
		if row.Workflow == nil || row.Workflow.Kind != "invoke" {
			continue
		}
		if !assert.NotNil(t, row.Workflow.ChildRunID, "the invoke %s names its child run", row.StepRef) {
			continue
		}
		child, err := p.run(ctx, *row.Workflow.ChildRunID)
		if assert.NoError(t, err) {
			assert.Equal(t, "completed", child["status"], "the child run of %s", row.StepRef)
			assert.Equal(t, runID, child["parent_run_id"], "the child run of %s", row.StepRef)
			assertJSON(t, row.Output, child["result"], "the output of the child run of "+row.StepRef)
		}
	}
	assertCleanup(t, p, run)
}

// assertCleanup checks the cleanup run that follows the run: a run of the same workflow, triggered by cleanup,
// with the input of the run, whose journal holds the cleanup release, completed. The REST API names no link from
// a run to its cleanup run, so the unique order of the input finds it.
func assertCleanup(t *testing.T, p *sdkProject, run map[string]any) {
	t.Helper()
	ctx := t.Context()
	order, _ := run["payload"].(map[string]any)["orderId"].(string)
	var (
		cleanups []map[string]any
		list     page[map[string]any]
	)
	err := p.until(ctx, "the cleanup run of "+order+" completed", func() (bool, error) {
		list = page[map[string]any]{}
		if err := p.api.get(ctx, "/v2/runs?triggered_by=cleanup&limit=100", &list); err != nil {
			return false, err
		}
		cleanups = cleanups[:0]
		for _, listed := range list.Data {
			// The list leaves the payload out; the run has it.
			id, _ := listed["id"].(string)
			r, err := p.run(ctx, id)
			if err != nil {
				return false, err
			}
			payload, _ := r["payload"].(map[string]any)
			if payload["orderId"] == order {
				cleanups = append(cleanups, r)
			}
		}
		return len(cleanups) == 1 && cleanups[0]["status"] == "completed", nil
	})
	require.NoError(t, err, "cleanup runs: %v", list.Data)
	cleanupID, _ := cleanups[0]["id"].(string)
	rows, err := p.journal(ctx, cleanupID)
	require.NoError(t, err)
	assert.Equal(t, []string{"cleanup release completed"}, rowLines(rows), "the journal of the cleanup run")
}

// rowLines are the rows of a journal as sorted lines: kind, name, branch, state, and the value or the
// declared error.
func rowLines(rows []journalRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		kind, branch := "", ""
		if r.Workflow != nil {
			kind = r.Workflow.Kind
			if r.Workflow.Branch != "" {
				branch = " [" + r.Workflow.Branch + "]"
			}
			if r.Workflow.Counter != 0 {
				branch += fmt.Sprintf(" #%d", r.Workflow.Counter)
			}
		}
		line := kind + " " + r.StepRef + branch + " " + r.Status
		switch {
		case r.Workflow != nil && len(r.Workflow.Error) > 0 && string(r.Workflow.Error) != "null":
			var declared struct {
				Type  string          `json:"type"`
				Retry bool            `json:"retry"`
				Data  json.RawMessage `json:"data"`
			}
			_ = json.Unmarshal(r.Workflow.Error, &declared)
			line += fmt.Sprintf(" %s retry=%t data=%s", declared.Type, declared.Retry, compactJSON(declared.Data))
		case kind == "patched" || kind == "defer" || kind == "sleep" || kind == "cleanup":
			// Their value is the SDK's own marker, not part of the contract.
		default:
			if value := compactJSON(r.Output); value != "" && value != "null" {
				line += " " + value
			}
		}
		out = append(out, line)
	}
	slices.Sort(out)
	return out
}

func compactJSON(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return string(raw)
	}
	out, _ := json.Marshal(v)
	return string(out)
}

func assertJSON(t *testing.T, want, got any, what string) {
	t.Helper()
	w, err := json.Marshal(want)
	require.NoError(t, err)
	if raw, ok := want.(json.RawMessage); ok {
		w = raw
	}
	g, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, string(w), string(g), what)
}

// crashCase starts the app with the crash switch at charge, which exits 86 right after the step is saved,
// starts it again without the switch, and checks that the run completes with each step saved once. start
// starts a process of the app that is ready for calls.
func crashCase(t *testing.T, p *sdkProject, env appEnv, slug, flavor string, start func(name string, env appEnv) *appProcess) {
	t.Helper()
	crashing := start("v2 crashing", env)
	order := orderID(flavor)
	runID := startFlow(t, p, slug, order)
	code, err := crashing.wait(flowPatience)
	require.NoError(t, err, "the crash switch did not fire")
	require.Equal(t, crashExitCode, code, "the app exits %d when the switch fires", crashExitCode)
	fired := crashing.lines(`"message":"crash switch fired"`)
	if assert.Len(t, fired, 1) {
		assert.Contains(t, fired[0], `"step":"charge"`)
	}

	again := env
	again.crashAfter = ""
	restarted := start("v2 after the crash", again)
	finishFlow(t, p, runID, order)
	assertFlow(t, p, runID, flavor, "v2", "v2")
	assert.Empty(t, restarted.lines(`"message":"crash switch fired"`))
	assert.Equal(t, 0, restarted.stop(), "the app exits 0 on SIGTERM")
}

// jobCases run the four jobs of the app.
func jobCases(t *testing.T, rep *report, at caseAt, p *sdkProject, jobs map[string]string) {
	t.Helper()
	t.Run(at.mode+" "+"job conformance-echo completes with its message", func(t *testing.T) {
		rep.track(t, at, "job conformance-echo completes with its message")
		ctx := t.Context()
		runID, err := p.triggerJob(ctx, jobs["conformance-echo"], map[string]any{"message": "hello"})
		require.NoError(t, err)
		run, err := p.awaitRun(ctx, runID, sdkPatience, "completed")
		require.NoError(t, err)
		assertJSON(t, map[string]any{"echo": "hello"}, run["result"], "the output")
		assert.EqualValues(t, 1, run["attempt"])
	})
	t.Run(at.mode+" "+"job conformance-decline fails with its declared error and is not retried", func(t *testing.T) {
		rep.track(t, at, "job conformance-decline fails with its declared error and is not retried")
		ctx := t.Context()
		runID, err := p.triggerJob(ctx, jobs["conformance-decline"], map[string]any{"reason": "nope"})
		require.NoError(t, err)
		run, err := p.awaitRun(ctx, runID, sdkPatience, "dead_letter", "failed")
		require.NoError(t, err)
		assert.EqualValues(t, 1, run["attempt"], "a declared error with retry false is not tried again")
		assert.Greater(t, run["max_attempts"], float64(1), "the job allows more than one attempt")
		assert.Equal(t, "non_retryable", run["failure_reason"])
		assert.Contains(t, fmt.Sprint(run["error"]), "nope")
		require.NoError(t, pause(ctx, 2*time.Second))
		again, err := p.run(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, run["status"], again["status"])
		assert.EqualValues(t, 1, again["attempt"])
	})
	t.Run(at.mode+" "+"job conformance-context sends a heartbeat, saves a checkpoint and run data", func(t *testing.T) {
		rep.track(t, at, "job conformance-context sends a heartbeat, saves a checkpoint and run data")
		ctx := t.Context()
		runID, err := p.triggerJob(ctx, jobs["conformance-context"], map[string]any{"key": "conformance", "value": map[string]any{"n": 1}})
		require.NoError(t, err)
		run, err := p.awaitRun(ctx, runID, sdkPatience, "completed")
		require.NoError(t, err)
		assertJSON(t, map[string]any{"attempt": 1, "previousCheckpoint": nil, "stored": map[string]any{"n": 1}}, run["result"], "the output")
		assert.NotNil(t, run["heartbeat_at"], "the heartbeat of the run")
		var checkpoints page[map[string]any]
		require.NoError(t, p.api.get(ctx, "/v2/runs/"+runID+"/checkpoints", &checkpoints))
		if assert.Len(t, checkpoints.Data, 1, "one checkpoint") {
			assertJSON(t, map[string]any{"attempt": 1, "key": "conformance"}, checkpoints.Data[0]["state"], "the checkpoint")
		}
		var state map[string]any
		require.NoError(t, p.api.get(ctx, "/v2/runs/"+runID+"/state", &state))
		stored, err := json.Marshal(state)
		require.NoError(t, err)
		assert.Contains(t, string(stored), `"conformance"`, "the run data holds the key")
		assert.Contains(t, string(stored), `{"n":1}`, "the run data holds the value")
	})
	t.Run(at.mode+" "+"job conformance-slow ends at its deadline", func(t *testing.T) {
		rep.track(t, at, "job conformance-slow ends at its deadline")
		ctx := t.Context()
		started := time.Now()
		runID, err := p.triggerJob(ctx, jobs["conformance-slow"], map[string]any{"ms": 20_000})
		require.NoError(t, err)
		run, err := p.awaitRun(ctx, runID, sdkPatience, "timed_out", "dead_letter", "failed")
		require.NoError(t, err)
		assert.Less(t, time.Since(started), 15*time.Second, "the attempt ended at the deadline, not after 20 s")
		assert.EqualValues(t, 1, run["attempt"])
		assert.NotEqual(t, "completed", run["status"])
	})
}

// slowJobTimeout is the timeout of conformance-slow in the job cases.
const slowJobTimeout = 2

// limitSlowJob gives conformance-slow a short timeout and one attempt.
func limitSlowJob(t *testing.T, p *sdkProject, jobID string) {
	t.Helper()
	var out map[string]any
	require.NoError(t, p.api.do(t.Context(), "PATCH", "/v2/jobs/"+jobID, map[string]any{"timeout_secs": slowJobTimeout, "max_attempts": 1}, &out))
}

var appJobs = []string{"conformance-echo", "conformance-decline", "conformance-context", "conformance-slow", "conformance-flaky"}

// jobIDs returns the ids of the jobs the app registered.
func jobIDs(t *testing.T, p *sdkProject) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, slug := range appJobs {
		id, err := p.jobID(t.Context(), slug)
		require.NoError(t, err)
		out[slug] = id
	}
	return out
}

// createWorkerJobs makes the rows of the app's jobs for a worker: a worker sends its job slugs when it
// connects, but the rows stay required. conformance-slow gets slowTimeout seconds and one attempt, and
// conformance-flaky is tried again after a second.
func createWorkerJobs(t *testing.T, p *sdkProject, slowTimeout int) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, slug := range appJobs {
		body := map[string]any{
			"project_id": p.ProjectID, "name": slug, "slug": slug, "dispatch_mode": "worker",
			"queue_name": "default", "max_attempts": 3, "timeout_secs": 60,
		}
		if slug == "conformance-slow" {
			body["max_attempts"], body["timeout_secs"] = 1, slowTimeout
		}
		if slug == "conformance-flaky" {
			body["max_attempts"], body["retry_strategy"], body["retry_delays_secs"] = 2, "custom", []int{1}
		}
		var job struct {
			ID string `json:"id"`
		}
		require.NoError(t, p.api.do(t.Context(), "POST", "/v2/jobs/", body, &job))
		out[slug] = job.ID
	}
	return out
}
