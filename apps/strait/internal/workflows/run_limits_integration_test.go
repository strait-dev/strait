//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"net/http/httptest"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

// limitsEnv runs calls of one project with its limits: the engine builds each call, the client runs it, and its saves
// come back over HTTP.
type limitsEnv struct {
	*branchDB

	saver  *workflows.Saver
	engine *workflows.Engine
	server *httptest.Server
	scope  store.ProjectScope
}

func newLimitsEnv(t *testing.T, limits workflows.RunLimits) *limitsEnv {
	t.Helper()
	e := &limitsEnv{branchDB: newBranchDB(t)}
	var err error
	e.scope, err = store.NewProjectScope(e.project)
	require.NoError(t, err)
	patch := domain.ProjectSettingsPatch{}
	if limits.Steps > 0 {
		patch.WorkflowMaxSteps = &limits.Steps
	}
	if limits.Branches > 0 {
		patch.WorkflowMaxBranches = &limits.Branches
	}
	require.NoError(t, e.q.UpdateProjectSettings(t.Context(), e.scope, patch))
	cache := workflows.NewLimitsCache(workflows.StoreRunLimits(e.q))
	e.saver = workflows.NewSaver(e.q)
	require.NoError(t, e.saver.SetLimits(cache))
	e.engine, err = workflows.NewEngine(e.q, workflows.EngineConfig{RunTokenKey: bigResultTokenKey, Limits: cache})
	require.NoError(t, err)
	steps := workflows.NewStepRoutes(e.saver, bigResultTokenKey)
	r := chi.NewRouter()
	r.Post("/v2/sdk/runs/{runID}/steps", steps.Save)
	r.Get("/v2/sdk/runs/{runID}/steps", steps.Read)
	e.server = httptest.NewServer(r)
	t.Cleanup(e.server.Close)
	return e
}

// next makes one call of the run under a claim and returns its outcome and the bytes of its body.
func (e *limitsEnv) next(t *testing.T, run string, claim int64, flow workflowclient.Workflow) (*workflowclient.Outcome, int) {
	t.Helper()
	_, err := e.pool.Exec(t.Context(), `UPDATE run_attempts SET claim_generation = $2, heartbeat_at = now() WHERE run_id = $1`, run, claim)
	require.NoError(t, err)
	body, err := e.engine.Body(t.Context(), e.scope, &store.WorkflowCallRun{
		RunID: run, ProjectID: e.project, Workflow: "big", CodeVersion: "v1", Claim: claim, Attempt: 1, IdempotencyKey: "ik",
	}, workflows.DefaultHTTPBudget, workflows.DefaultHTTPTimeout)
	require.NoError(t, err)
	var call workflowclient.Call
	require.NoError(t, json.Unmarshal(body, &call))
	now := time.Now()
	token, err := workflows.SignCallToken(bigResultTokenKey, workflows.CallToken{
		Subject: run, Attempt: 1, Claim: claim, ProjectID: e.project, MaxSteps: call.Limits.Steps,
	}, now, now.Add(5*time.Minute))
	require.NoError(t, err)
	transport := &workflowclient.HTTPTransport{API: e.server.URL, Client: e.server.Client(), RunID: run, Token: token}
	return workflowclient.Execute(t.Context(), &call, flow, workflowclient.Env{Transport: transport}, now), len(body)
}

// peakHeap samples the heap of the test process, which holds the client and the server, until stop is called.
func peakHeap(t *testing.T) (stop func() uint64) {
	t.Helper()
	runtime.GC()
	ctx, cancel := context.WithCancel(t.Context())
	peak := make(chan uint64, 1)
	tasks.New(t).Go(func() {
		var most uint64
		for ctx.Err() == nil {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			most = max(most, m.HeapAlloc)
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
		peak <- most
	})
	return func() uint64 {
		cancel()
		return <-peak
	}
}

// WFL-028: a project that sets 10,000 steps gets them: the run saves each step once, ends over as many calls as its
// budget needs, replays from its journal, and its 10,001st step ends it.
func TestRunLimits_WFL028_ARunOf10000Steps(t *testing.T) {
	t.Parallel()
	const steps = workflows.MaxRunSteps
	e := newLimitsEnv(t, workflows.RunLimits{Steps: steps})
	run := e.run(t)
	ran, at := make([]int, steps+1), make([]time.Time, steps+1)
	flow := func(n int) workflowclient.Workflow {
		return func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			for i := range n {
				if _, err := c.Run("step-"+strconv.Itoa(i), func(context.Context, workflowclient.StepInfo) (any, error) {
					ran[i]++
					at[i] = time.Now()
					return i, nil
				}); err != nil {
					return nil, err
				}
			}
			return n, nil
		}
	}

	stop := peakHeap(t)
	began := time.Now()
	claim, largest := int64(0), 0
	for {
		claim++
		require.Less(t, claim, int64(20), "the run makes no progress")
		out, size := e.next(t, run, claim, flow(steps))
		largest = max(largest, size)
		if out.Outcome == workflowclient.OutcomeCompleted {
			break
		}
		require.Equal(t, workflowclient.OutcomeContinue, out.Outcome, "%+v", out)
	}
	took := time.Since(began)

	began = time.Now()
	out, _ := e.next(t, run, claim+1, flow(steps))
	require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
	t.Logf("10,000 steps: %s in %d calls, one of the first 1,000 %s, one of the last 1,000 %s, a replay of all of them %s, peak heap %d MiB, largest call %d KiB",
		took.Round(time.Millisecond), claim, at[1000].Sub(at[0])/1000, at[steps-1].Sub(at[steps-1001])/1000,
		time.Since(began).Round(time.Millisecond), stop()>>20, largest>>10)

	out, _ = e.next(t, run, claim+2, flow(steps+1))
	assert.Equal(t, workflowclient.OutcomeFailed, out.Outcome)
	require.NotNil(t, out.Error)
	assert.Equal(t, "strait.too_many_steps", out.Error.Type)
	for i := range steps {
		require.Equal(t, 1, ran[i], "step %d ran once", i)
	}
	var rows int
	require.NoError(t, e.pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&rows))
	assert.Equal(t, steps, rows)
}

// WFL-138: a project that sets 1,000 branches gets them in one all, and the server refuses one more.
func TestRunLimits_WFL138_AnAllOf1000Branches(t *testing.T) {
	t.Parallel()
	const branches = workflows.MaxRunBranches
	e := newLimitsEnv(t, workflows.RunLimits{Steps: workflows.MaxRunSteps, Branches: branches})
	run := e.run(t)
	flow := func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		items := make([]workflowclient.Branch, branches)
		for i := range items {
			items[i] = workflowclient.Branch{Label: strconv.Itoa(i), Run: func(c *workflowclient.Context) (any, error) {
				return c.Run("work", func(context.Context, workflowclient.StepInfo) (any, error) { return i, nil })
			}}
		}
		done, err := c.All("pages", items)
		return len(done), err
	}
	stop := peakHeap(t)
	began := time.Now()
	claim := int64(1)
	out, _ := e.next(t, run, claim, flow)
	for ; out.Outcome == workflowclient.OutcomeContinue && claim < 20; claim++ {
		out, _ = e.next(t, run, claim+1, flow)
	}
	require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
	t.Logf("1,000 branches: %s in %d calls, peak heap %d MiB", time.Since(began).Round(time.Millisecond), claim, stop()>>20)

	caller := workflows.Caller{RunID: run, ProjectID: e.project, Attempt: 1, Claim: claim, MaxSteps: workflows.MaxRunSteps}
	save := func(branch string) error {
		_, err := e.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{{
			Branch: branch, Name: "more", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 1, Result: json.RawMessage(`1`),
		}}})
		return err
	}
	var refused *workflows.ProtocolError
	require.ErrorAs(t, save("pages:0:one-more"), &refused)
	assert.Equal(t, workflows.CodeBadRequest, refused.Code)
	require.NoError(t, save("pages:0:999"), "a branch that is there goes on")
	require.NoError(t, save("pages:1:one-more"), "another group has branches of its own")
}

// WFL-138: the server counts the branches of an all, a race, a nested group and a select, whatever the client does.
func TestRunLimits_WFL138_TheServerCountsTheBranchesOfEveryConstruct(t *testing.T) {
	t.Parallel()
	e := newLimitsEnv(t, workflows.RunLimits{Branches: 3})
	for name, group := range map[string]string{"an all or a race": "g:0:", "a nested group": "g:0:a/inner:2:"} {
		t.Run(name, func(t *testing.T) {
			run := e.run(t)
			caller := workflows.Caller{RunID: run, ProjectID: e.project, Attempt: 1, Claim: 1}
			step := func(label int) workflows.StepWrite {
				return workflows.StepWrite{
					Branch: group + strconv.Itoa(label), Name: "work", Type: string(domain.StepTypeRun),
					State: workflows.StepCompleted, Attempt: 1, Result: json.RawMessage(`1`),
				}
			}
			var refused *workflows.ProtocolError
			_, err := e.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{step(0), step(1), step(2), step(3)}})
			require.ErrorAs(t, err, &refused, "one save with a branch too many")
			_, err = e.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{step(0), step(1), step(2)}})
			require.NoError(t, err)
			_, err = e.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{step(3)}})
			require.ErrorAs(t, err, &refused, "a branch too many over two saves")
			assert.Equal(t, workflows.CodeBadRequest, refused.Code)
			sleep := step(4)
			sleep.Type, sleep.State, sleep.Result, sleep.Wait = string(domain.StepTypeSleep), workflows.StepWaiting, nil, json.RawMessage(`{"ms":1000}`)
			_, err = e.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{sleep}})
			require.ErrorAs(t, err, &refused, "a wait opens no branch too many")
			assert.Len(t, e.rows(t, run), 3)
		})
	}
	t.Run("a select", func(t *testing.T) {
		run := e.run(t)
		caller := workflows.Caller{RunID: run, ProjectID: e.project, Attempt: 1, Claim: 1}
		choose := func(n int) error {
			waits := map[string]any{}
			for i := range n {
				waits[fmt.Sprintf("w%d", i)] = map[string]any{"ms": 60_000}
			}
			raw, err := json.Marshal(waits)
			require.NoError(t, err)
			_, err = e.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{{
				Name: "first", Type: string(domain.StepTypeSelect), State: workflows.StepWaiting, Branches: raw,
			}}})
			return err
		}
		var refused *workflows.ProtocolError
		require.ErrorAs(t, choose(4), &refused)
		require.NoError(t, choose(3))
	})
}

// WFL-147: the cleanup run gets the deadline the project set, and five minutes without a setting.
func TestRunLimits_WFL147_TheCleanupDeadlineIsTheOneOfTheProject(t *testing.T) {
	t.Parallel()
	b := newBranchDB(t)
	scope, err := store.NewProjectScope(b.project)
	require.NoError(t, err)
	for _, tc := range []struct{ secs, want int }{{0, 300}, {60, 60}, {3600, 3600}} {
		if tc.secs > 0 {
			require.NoError(t, b.q.UpdateProjectSettings(t.Context(), scope, domain.ProjectSettingsPatch{WorkflowCleanupTimeoutSecs: &tc.secs}))
		}
		run := b.run(t)
		_, err := b.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{b.saveOf(run, write("", "undo", 0, "defer", "completed"))})
		require.NoError(t, err)
		_, err = b.pool.Exec(t.Context(), `UPDATE runs SET state = 'canceled', finished_at = now() WHERE id = $1`, run)
		require.NoError(t, err)
		var got int
		require.NoError(t, b.pool.QueryRow(t.Context(), `
			SELECT extract(epoch FROM c.deadline_at - c.scheduled_at)::int FROM workflow_cleanups l
			JOIN runs c ON c.id = l.cleanup_run_id JOIN timers t ON t.subject_id = c.id::text AND t.fire_at = c.deadline_at
			WHERE l.parent_run_id = $1`, run).Scan(&got))
		assert.Equal(t, tc.want, got)
	}
	_, err = b.pool.Exec(t.Context(), `UPDATE project_settings SET workflow_cleanup_timeout_secs = 59 WHERE project_id = $1`, b.project)
	require.Error(t, err, "a minute is the least")
}
