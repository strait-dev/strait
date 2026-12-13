//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// lostTransitionBound is how long a step whose transition a kill undid may stay
// unfinished, with the harness's 1 s reaper interval. The reaper takes it up 10 s
// after its job run finished, so the shipped 30 s interval still recovers it
// inside the 45 s failover bar (DUR-006).
const lostTransitionBound = 20 * time.Second

// napBound is how long the sleeping pipeline runs may take to finish once a
// surviving engine process is up. Timers need no sweep to be found again.
const napBound = 30 * time.Second

// shapePipeline creates a pipeline from step bodies, giving each step without a
// type its own job on the stack's endpoint.
func shapePipeline(ctx context.Context, t *testing.T, s *Stack, name string, steps []map[string]any) string {
	t.Helper()
	require.NoError(t, s.ensureProject(ctx))
	for _, step := range steps {
		if step["step_type"] != nil {
			continue
		}
		ref, ok := step["step_ref"].(string)
		require.True(t, ok)
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: name + "-" + ref, MaxAttempts: 10}, JobOptions{EndpointURL: s.Endpoint.URL()})
		require.NoError(t, err)
		step["job_id"] = jobID
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v1/workflows/", "", map[string]any{
		"project_id": s.projectID, "name": name, "slug": name, "steps": steps,
	}, &out)
	require.NoError(t, err)
	require.NotEmpty(t, out.ID, "create pipeline answered %d", status)
	return out.ID
}

// stepCounts returns, for each step ref of a pipeline run, its status and how
// many job runs were ever created for it.
func stepCounts(ctx context.Context, t *testing.T, s *Stack, runID string) (status map[string]string, jobRuns map[string]int) {
	t.Helper()
	rows, err := s.DB.Query(ctx, `
		SELECT sr.step_ref, sr.status, (SELECT count(*) FROM runs r WHERE r.workflow_step_run_id = sr.id)
		  FROM workflow_step_runs sr
		 WHERE sr.workflow_run_id = $1`, runID)
	require.NoError(t, err)
	defer rows.Close()
	status, jobRuns = map[string]string{}, map[string]int{}
	for rows.Next() {
		var ref, state string
		var n int
		require.NoError(t, rows.Scan(&ref, &state, &n))
		status[ref], jobRuns[ref] = state, n
	}
	require.NoError(t, rows.Err())
	return status, jobRuns
}

func countRows(ctx context.Context, t *testing.T, s *Stack, query string) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRow(ctx, query).Scan(&n))
	return n
}

// startArmed starts a stopped process with one kill point armed for this
// incarnation only.
func startArmed(ctx context.Context, t *testing.T, p *Process, point crashpoint.Point) {
	t.Helper()
	p.SetEnv(crashpoint.EnvVar, string(point))
	require.NoError(t, p.Start(ctx))
	p.UnsetEnv(crashpoint.EnvVar)
}

func startTwoWorkers(t *testing.T) (s *Stack, first, second *Process) {
	t.Helper()
	s = Start(t, Config{Processes: []ProcessSpec{
		{Name: "api", Mode: ModeAPI},
		{Name: "worker-1", Mode: ModeWorker},
		{Name: "worker-2", Mode: ModeWorker},
	}})
	first, second = s.Process("worker-1"), s.Process("worker-2")
	return s, first, second
}

func TestPipelineKilledBeforeDependentsStart(t *testing.T) {
	t.Run("PIPE-194 an engine process killed between a step ending and its dependents starting starts each once", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		s, w1, w2 := startTwoWorkers(t)
		pipelineID := shapePipeline(ctx, t, s, "fan-in", []map[string]any{
			{"step_ref": "left"},
			{"step_ref": "right"},
			{"step_ref": "join", "depends_on": []string{"left", "right"}},
			{"step_ref": "report", "depends_on": []string{"left", "right"}},
		})
		require.NoError(t, w1.Kill())
		require.NoError(t, w2.Kill())
		require.NoError(t, waitExit(ctx, w1))
		require.NoError(t, waitExit(ctx, w2))
		startArmed(ctx, t, w1, crashpoint.WorkflowBeforeStartReady)

		// Only the second parent to finish makes dependents ready, so the kill
		// lands in its transition.
		runID, err := s.TriggerPipeline(ctx, pipelineID, "fan-in-1")
		require.NoError(t, err)
		require.NoError(t, waitExit(ctx, w1))
		killed := time.Now()
		require.Equal(t, 1, w1.CrashpointHits()[crashpoint.WorkflowBeforeStartReady])

		status, jobRuns := stepCounts(ctx, t, s, runID)
		assert.ElementsMatch(t, []string{string(domain.StepCompleted), string(domain.StepRunning)},
			[]string{status["left"], status["right"]}, "the interrupted parent's end is undone whole")
		assert.Zero(t, jobRuns["join"]+jobRuns["report"], "no dependent started")

		require.NoError(t, w2.Start(ctx))
		wctx, done := context.WithTimeout(ctx, time.Minute)
		defer done()
		_, err = s.WaitPipeline(wctx, runID, pipelineIs(domain.WfStatusCompleted))
		require.NoError(t, err)
		assert.Less(t, time.Since(killed), lostTransitionBound)

		_, jobRuns = stepCounts(ctx, t, s, runID)
		assert.Equal(t, map[string]int{"left": 1, "right": 1, "join": 1, "report": 1}, jobRuns)
		effects := s.Endpoint.Effects()
		assert.Len(t, effects, 4)
		for key, n := range effects {
			assert.Equal(t, 1, n, "effects for job run %s", key)
		}
	})
}

func TestTimerLeaderKilledMidBatch(t *testing.T) {
	t.Run("PIPE-196 sleeps whose timer leader is killed before and after their wake time each end once", func(t *testing.T) {
		const runs = 25
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		s, w1, w2 := startTwoWorkers(t)
		pipelineID := shapePipeline(ctx, t, s, "naps", []map[string]any{
			{"step_ref": "nap", "step_type": string(domain.WorkflowStepTypeSleep), "sleep_duration_secs": 3600},
			{"step_ref": "after", "depends_on": []string{"nap"}},
		})
		ids := make([]string, runs)
		for i := range ids {
			id, err := s.TriggerPipeline(ctx, pipelineID, fmt.Sprintf("nap-%d", i))
			require.NoError(t, err)
			ids[i] = id
		}
		const sleepTimers = `SELECT count(*) FROM timers WHERE kind = 'sleep'`
		require.Equal(t, runs, countRows(ctx, t, s, sleepTimers))

		// The first kill is during the sleep, before the wake time.
		require.NoError(t, w1.Kill())
		require.NoError(t, w2.Kill())
		require.NoError(t, waitExit(ctx, w1))
		require.NoError(t, waitExit(ctx, w2))
		startArmed(ctx, t, w1, crashpoint.TimersBeforeCommit)

		// Every sleep comes due at once, so the leader takes them in one batch.
		_, err := s.DB.Exec(ctx, `
			WITH due AS (UPDATE timers SET fire_at = now() WHERE kind = 'sleep')
			SELECT pg_notify('strait_timers', '')`)
		require.NoError(t, err)
		require.NoError(t, waitExit(ctx, w1))
		require.Equal(t, 1, w1.CrashpointHits()[crashpoint.TimersBeforeCommit])

		assert.Equal(t, runs, countRows(ctx, t, s, sleepTimers), "an unfinished batch keeps its timers")
		assert.Equal(t, runs, countRows(ctx, t, s,
			`SELECT count(*) FROM workflow_step_runs WHERE step_ref = 'nap' AND status = 'waiting'`))
		assert.Zero(t, countRows(ctx, t, s, `SELECT count(*) FROM runs WHERE workflow_step_run_id IS NOT NULL`))

		require.NoError(t, w2.Start(ctx))
		wctx, done := context.WithTimeout(ctx, napBound)
		defer done()
		for _, id := range ids {
			_, err := s.WaitPipeline(wctx, id, pipelineIs(domain.WfStatusCompleted))
			require.NoError(t, err)
		}

		for _, id := range ids {
			_, jobRuns := stepCounts(ctx, t, s, id)
			assert.Equal(t, 1, jobRuns["after"], "pipeline run %s", id)
		}
		effects := s.Endpoint.Effects()
		assert.Len(t, effects, runs)
		for key, n := range effects {
			assert.Equal(t, 1, n, "effects for job run %s", key)
		}
		assert.Zero(t, countRows(ctx, t, s, sleepTimers))
		assert.Zero(t, countRows(ctx, t, s, `SELECT count(*) FROM workflow_dead_letters`))
	})
}
