//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/workflowclient"
)

// fiveSteps is a workflow of five steps.
var fiveSteps = WorkflowShape{Steps: []string{"s1", "s2", "s3", "s4", "s5"}}

// TestWorkflowPostgresFailover kills the primary of the database while workflow runs make calls and sleep, and
// promotes its standby five seconds later.
func TestWorkflowPostgresFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	s, pair := StartOnPair(t, Config{}, PairConfig{})
	s.WatchWorkflows(t, map[string]WorkflowShape{"slow": fiveSteps, "nap": workflowSleep})
	w := &workflowApp{}
	app, err := s.StartWorkflowApp(ctx, "v1",
		WorkflowSpec{Slug: "slow", Code: w.slowFlow(fiveSteps, 700*time.Millisecond)},
		WorkflowSpec{Slug: "nap", Code: w.sleepFlow(3 * time.Second)})
	require.NoError(t, err)
	w.app = app

	runs := make([]string, 0, 6)
	for i := range 4 {
		run, err := app.Trigger(ctx, "slow", fmt.Sprintf("slow-%d", i), nil)
		require.NoError(t, err)
		runs = append(runs, run)
	}
	for i := range 2 {
		run, err := app.Trigger(ctx, "nap", fmt.Sprintf("nap-%d", i), nil)
		require.NoError(t, err)
		runs = append(runs, run)
	}
	require.NoError(t, sleepCtx(ctx, 1500*time.Millisecond))
	require.NoError(t, pair.KillPrimary(ctx))
	require.NoError(t, sleepCtx(ctx, 5*time.Second))
	require.NoError(t, pair.PromoteStandby(ctx))

	t.Run("DUR-026 a Postgres failover while workflows run: every run completes, with no lost and no repeated effect", func(t *testing.T) {
		for _, run := range runs {
			waitCompleted(t, ctx, s, run)
			journal := journalByName(t, ctx, s, run)
			effects := app.RunEffects(run)
			for name, row := range journal {
				assert.Equal(t, "completed", row.State, "step %s of %s", name, run)
				if row.Kind == "run" {
					assert.Equal(t, 1, effects[name], "step %s of %s made its effect %d times", name, run, effects[name])
				}
			}
		}
		for _, p := range s.Processes() {
			assert.True(t, p.Running(), "%s runs after the failover", p.Name())
		}
	})
}

// TestWorkflowDeployWhileWaiting deploys new code while a run sleeps: the customer serves a new code version at a
// new address, and every strait process restarts. The run stays on the version it was triggered on.
func TestWorkflowDeployWhileWaiting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s, w1 := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"nap": workflowSleep},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "nap", Code: w.sleepFlow(6 * time.Second)}}
		})
	old, err := w1.app.Trigger(ctx, "nap", "pinned", nil)
	require.NoError(t, err)
	_, err = s.WaitWorkflowRun(ctx, old, "waiting")
	require.NoError(t, err)

	w2 := &workflowApp{}
	app2, err := s.StartWorkflowApp(ctx, "v2", WorkflowSpec{Slug: "nap", Code: w2.sleepFlow(time.Second)})
	require.NoError(t, err)
	w2.app = app2
	for _, p := range s.Processes() {
		require.NoError(t, p.Restart(ctx))
	}

	t.Run("DUR-082 a deploy of new code and of the engines while a run waits: the run stays pinned and completes on its version", func(t *testing.T) {
		waitCompleted(t, ctx, s, old)
		calls := w1.app.CallsOf(old)
		require.GreaterOrEqual(t, len(calls), 2, "the run was called after its wake")
		for _, c := range calls {
			assert.Equal(t, "v1", c.CodeVersion, "a call of the pinned run")
		}
		assert.Empty(t, app2.CallsOf(old), "the new code got no call of the pinned run")

		fresh, err := app2.Trigger(ctx, "nap", "after-deploy", nil)
		require.NoError(t, err)
		waitCompleted(t, ctx, s, fresh)
		assert.Empty(t, w1.app.CallsOf(fresh), "a run triggered after the deploy is not on the old code")
		for _, c := range app2.CallsOf(fresh) {
			assert.Equal(t, "v2", c.CodeVersion)
		}
	})
}

// waitingRunsEnv sets how many runs TestWorkflowManyWaitingRuns makes. The row asks for 100,000; the default
// keeps the test in the time of a pull request.
const waitingRunsEnv = "STRAIT_CRASH_WAITING_RUNS"

// TestWorkflowManyWaitingRuns puts many runs to sleep at once, kills an engine while they wait, and checks that
// the memory of the engines does not grow with the runs that wait, and that each run wakes and completes.
func TestWorkflowManyWaitingRuns(t *testing.T) {
	n := 1000
	if v := os.Getenv(waitingRunsEnv); v != "" {
		var err error
		n, err = strconv.Atoi(v)
		require.NoError(t, err, waitingRunsEnv)
	}
	nap := 30*time.Second + time.Duration(n/100)*time.Second
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute+time.Duration(n)*20*time.Millisecond))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"nap": workflowSleep},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "nap", Code: w.sleepFlow(nap)}}
		})
	engines := []*Process{s.Process("engine-1"), s.Process("engine-2")}
	resident := func() map[string]int64 {
		out := map[string]int64{}
		for _, p := range engines {
			b, err := p.ResidentBytes()
			require.NoError(t, err)
			out[p.Name()] = b
		}
		return out
	}
	require.NoError(t, sleepCtx(ctx, 3*time.Second))
	before := resident()

	keys := make([]int, n)
	for i := range keys {
		keys[i] = i
	}
	triggeredAt := time.Now()
	runs, err := tick.Map(ctx, 16, "trigger", keys, func(ctx context.Context, i int) (string, error) {
		return w.app.Trigger(ctx, "nap", fmt.Sprintf("waiting-%d", i), nil)
	})
	require.NoError(t, err)
	countWaiting := func() int {
		var c int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'workflow' AND state = 'waiting'`,
			s.ProjectID()).Scan(&c))
		return c
	}
	require.NoError(t, pollFor(ctx, 200*time.Millisecond, func() bool { return countWaiting() == n }), "all runs wait")
	waiting := resident()
	t.Logf("%d runs wait; engine memory before %v, while they wait %v", n, before, waiting)

	// A kill while they wait loses nothing: the waits are rows and timers.
	require.NoError(t, engines[0].Restart(ctx))
	// The bound of waitCompleted counts from a nap's end, not from when the last run fell asleep: with many runs
	// the triggers take minutes and no nap ends before the first one's.
	require.NoError(t, sleepCtx(ctx, time.Until(triggeredAt.Add(nap))))
	for _, run := range runs {
		waitCompleted(t, ctx, s, run)
	}
	var peak int
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT coalesce(max(c), 0) FROM (
			SELECT count(*) AS c FROM workflow_run_waits w JOIN runs r ON r.id = w.run_id
			WHERE r.project_id = $1 AND w.kind = 'sleep' GROUP BY date_trunc('second', w.closed_at)) s`, s.ProjectID()).Scan(&peak))
	t.Logf("peak wakes in one second: %d", peak)

	t.Run("DUR-087 many waiting runs: engine memory stays flat, and every run wakes and completes", func(t *testing.T) {
		for name, b := range waiting {
			// A run that waits is a row: the engine keeps nothing for it. The bound allows for the heap of the calls
			// that put the runs to sleep, not for memory that grows with each waiting run.
			assert.Less(t, b-before[name], int64(96<<20)+int64(n)*512, "%s grew from %d to %d bytes", name, before[name], b)
		}
		for _, run := range runs {
			effects := w.app.RunEffects(run)
			assert.Equal(t, 1, effects["a"], "run %s", run)
			assert.Equal(t, 1, effects["c"], "run %s", run)
		}
		assert.Positive(t, peak)
	})
}

// bigShape is the shape of bigFlow.
var bigShape = WorkflowShape{Steps: []string{"big", "after"}}

// bigFlow saves a result of size bytes, over the inline limit of a call, then a step whose result is the length
// of what the first one returned.
func (w *workflowApp) bigFlow(size int) workflowclient.Workflow {
	big := `{"rows":"` + strings.Repeat("x", size) + `"}`
	return func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		v, err := w.app.ResultStep(c, "big", big)
		if err != nil {
			return nil, err
		}
		if _, err := w.app.ResultStep(c, "after", strconv.Itoa(len(v))); err != nil {
			return nil, err
		}
		return map[string]any{"size": len(v)}, nil
	}
}

// TestWorkflowBigResultCrash kills the API between the upload of a large step result to object storage and the
// save of the journal row that refers to it.
func TestWorkflowBigResultCrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	objects := StartObjectStore(t)
	size := 1 << 20
	s, w := startWorkflowStack(t, ctx, Config{Env: objects.Env()}, map[string]WorkflowShape{"big": bigShape},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "big", Code: w.bigFlow(size)}}
		})
	var run string
	killAt(t, ctx, s.Process(apiName), crashpoint.WorkflowBeforeStepSave, nil, func() {
		var err error
		run, err = w.app.Trigger(ctx, "big", "big-result", nil)
		require.NoError(t, err)
	})
	waitCompleted(t, ctx, s, run)

	t.Run("WFL-229 a kill between the object write and the journal row of a 1 MB result: the result is saved once", func(t *testing.T) {
		journal := journalByName(t, ctx, s, run)
		require.Len(t, journal, len(bigShape.Steps))
		assert.Empty(t, journal["big"].Result, "the result is not inline")
		assert.NotEmpty(t, journal["big"].ResultRef, "the row refers to the stored value")
		assert.Equal(t, strconv.Itoa(size+len(`{"rows":""}`)), journal["after"].Result, "the next step read the same bytes")
		assert.Equal(t, 1, w.app.RunEffects(run)["big"], "one effect for the key of the step")
		require.GreaterOrEqual(t, objects.Puts(), 1, "the value was written before the kill")

		var used, other int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE x.owner_id IS NOT NULL), count(*) FILTER (WHERE x.owner_id IS NULL)
			FROM big_values v
			LEFT JOIN big_value_refs x ON x.value_id = v.id AND x.owner_kind = 'run' AND x.owner_id::text = $1
			WHERE v.project_id::text = $2`, run, s.ProjectID()).Scan(&used, &other))
		assert.Equal(t, 1, used, "the run owns one value")
		t.Logf("%d objects written, %d values the run does not own wait for the sweep", objects.Puts(), other)
	})
}
