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
	"strait/internal/testutil/tasks"
)

// requireOneCallPerStep checks that every step of a pipeline run has exactly the job runs named, and
// that the customer endpoint did each job run once.
func requireOneCallPerStep(ctx context.Context, t *testing.T, s *Stack, runID string, steps ...string) {
	t.Helper()
	status, jobRuns := stepCounts(ctx, t, s, runID)
	for _, ref := range steps {
		assert.Equal(t, string(domain.StepCompleted), status[ref], "step %s", ref)
		assert.Equal(t, 1, jobRuns[ref], "job runs of step %s", ref)
	}
	effects := s.Endpoint.Effects()
	assert.Len(t, effects, len(steps))
	for key, n := range effects {
		assert.Equal(t, 1, n, "effects for job run %s", key)
	}
}

// TestPipelineStepStartKilledBeforeCommit kills a process inside the transaction that makes the job run
// of a step, after the job run and its ready event were written and before the commit.
func TestPipelineStepStartKilledBeforeCommit(t *testing.T) {
	t.Run("PIPE-193 a process killed after the job run of a step was made and before the step was marked running leaves no second job run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		s, w1, w2 := startTwoWorkers(t)
		api := s.Process("api")
		pipelineID := shapePipeline(ctx, t, s, "step-start", []map[string]any{
			{"step_ref": "first"},
			{"step_ref": "second", "depends_on": []string{"first"}},
		})

		// The first step: the API makes its job run when it creates the run.
		require.NoError(t, api.Kill())
		require.NoError(t, waitExit(ctx, api))
		startArmed(ctx, t, api, crashpoint.QueueBeforeEnqueueCommit)
		wg := tasks.New(t)
		var firstRun string
		var triggerErr error
		wg.Go(func() { firstRun, triggerErr = s.TriggerPipeline(ctx, pipelineID, "first-step") })
		require.NoError(t, waitExit(ctx, api))
		require.Equal(t, 1, api.CrashpointHits()[crashpoint.QueueBeforeEnqueueCommit])
		assert.Zero(t, countRows(ctx, t, s, `SELECT count(*) FROM runs WHERE pipeline_step_run_id IS NOT NULL`),
			"the job run of the killed transaction is not left")
		assert.Zero(t, countRows(ctx, t, s, `SELECT count(*) FROM pipeline_step_runs WHERE job_run_id IS NOT NULL`),
			"no step is marked running with a job run that is gone")

		require.NoError(t, api.Start(ctx))
		wg.Wait()
		require.NoError(t, triggerErr)
		wctx, done := context.WithTimeout(ctx, time.Minute)
		defer done()
		_, err := s.WaitPipeline(wctx, firstRun, pipelineIs(domain.WfStatusCompleted))
		require.NoError(t, err)
		requireOneCallPerStep(ctx, t, s, firstRun, "first", "second")

		// A dependent step: an engine process makes its job run when the step before it ends.
		for _, w := range []*Process{w1, w2} {
			require.NoError(t, w.Kill())
			require.NoError(t, waitExit(ctx, w))
		}
		startArmed(ctx, t, w1, crashpoint.QueueBeforeEnqueueCommit)
		secondRun, err := s.TriggerPipeline(ctx, pipelineID, "second-step")
		require.NoError(t, err)
		require.NoError(t, waitExit(ctx, w1))
		require.Equal(t, 1, w1.CrashpointHits()[crashpoint.QueueBeforeEnqueueCommit])
		status, jobRuns := stepCounts(ctx, t, s, secondRun)
		assert.Zero(t, jobRuns["second"], "the job run of the killed transaction is not left")
		assert.NotEqual(t, string(domain.StepRunning), status["second"])

		require.NoError(t, w2.Start(ctx))
		_, err = s.WaitPipeline(wctx, secondRun, pipelineIs(domain.WfStatusCompleted))
		require.NoError(t, err)
		status, jobRuns = stepCounts(ctx, t, s, secondRun)
		assert.Equal(t, map[string]int{"first": 1, "second": 1}, jobRuns)
		assert.Equal(t, map[string]string{"first": "completed", "second": "completed"}, status)
	})
}

// TestPipelineJobStepOnAWorkerSurvivesItsGateway kills the gateway a worker holds a job step on.
func TestPipelineJobStepOnAWorkerSurvivesItsGateway(t *testing.T) {
	t.Run("PIPE-195 a gateway killed while a worker runs a job step retries the attempt with the same key", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
		defer cancel()
		g := startGatewayStack(ctx, t, roomyGateways, 2)
		pipelineID := shapePipeline(ctx, t, g.Stack, "worker-step", []map[string]any{
			{"step_ref": "first", "step_type": string(domain.PipelineStepTypeJob), "job_id": g.jobID},
			{"step_ref": "second", "step_type": string(domain.PipelineStepTypeJob), "job_id": g.jobID, "depends_on": []string{"first"}},
		})

		// The first worker is alone on the first gateway, so it gets the first step and holds it.
		holder := g.worker(ctx, t, "holder", g.addrs[:1], func(c *WorkerClientConfig) { c.NoReconnect = true })
		holder.Hold()
		runID, err := g.TriggerPipeline(ctx, pipelineID, "worker-step-1")
		require.NoError(t, err)
		held, err := holder.WaitTasks(ctx, 1)
		require.NoError(t, err)
		taker := g.worker(ctx, t, "taker", g.addrs[1:], nil)

		require.NoError(t, g.Process("gateway-1").Kill())

		wctx, done := context.WithTimeout(ctx, recoveryBound)
		defer done()
		_, err = g.WaitPipeline(wctx, runID, pipelineIs(domain.WfStatusCompleted))
		require.NoError(t, err)

		status, jobRuns := stepCounts(ctx, t, g.Stack, runID)
		assert.Equal(t, map[string]string{"first": "completed", "second": "completed"}, status)
		assert.Equal(t, map[string]int{"first": 1, "second": 1}, jobRuns, "no step has a second job run")
		var firstRunID string
		require.NoError(t, g.DB.QueryRow(ctx, `
			SELECT job_run_id::text FROM pipeline_step_runs WHERE pipeline_run_id = $1 AND step_ref = 'first'`, runID).Scan(&firstRunID))
		require.Equal(t, firstRunID, rawRunID(held[0].RunID), "the held task is the job run of the first step")

		attempts := map[int32]int{}
		var again []Task
		for _, task := range append(holder.Tasks(), taker.Tasks()...) {
			if rawRunID(task.RunID) != firstRunID {
				continue
			}
			again = append(again, task)
			assert.Equal(t, held[0].IdempotencyKey, task.IdempotencyKey, "every attempt carries the key of the first")
			attempts[task.Attempt]++
		}
		require.Greater(t, len(again), 1, "the taker was offered the attempt the dead gateway held")
		for attempt, n := range attempts {
			assert.Equal(t, 1, n, "attempt %d has two owners", attempt)
		}
		assert.Equal(t, 1, answered(again), "the step has one answer")
	})
}

// TestPipelineKilledEverySecond kills an engine process every second for a minute while a pipeline of 30
// steps runs, with a diamond and a step that retries.
func TestPipelineKilledEverySecond(t *testing.T) {
	t.Run("PIPE-198 an engine process killed every second for a minute during a 30 step pipeline runs each step once per attempt", func(t *testing.T) {
		const (
			steps  = 30
			window = time.Minute
		)
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
		defer cancel()
		s, w1, w2 := startTwoWorkers(t)
		engines := []*Process{w1, w2}
		// A step that fails its first attempt and is retried after a second.
		// Every call takes up to four seconds, so that the pipeline is still running when the minute
		// ends and the kills land inside calls.
		slow := s.NewEndpoint(EndpointConfig{Dedupe: true, MaxLatency: 4 * time.Second})
		slowJob, err := s.CreateJobWith(ctx, JobSpec{Name: "slow", MaxAttempts: 10}, JobOptions{EndpointURL: slow.URL()})
		require.NoError(t, err)
		flaky := s.NewEndpoint(EndpointConfig{Dedupe: true, FailAttempts: 1})
		flakyJob, err := s.CreateJobWith(ctx, JobSpec{Name: "flaky", MaxAttempts: 10}, JobOptions{
			EndpointURL: flaky.URL(),
			Fields:      map[string]any{"retry_policy": map[string]any{"jitter_pct": 0}},
		})
		require.NoError(t, err)
		job := func(ref string, dependsOn ...string) map[string]any {
			step := map[string]any{"step_ref": ref, "step_type": string(domain.PipelineStepTypeJob), "job_id": slowJob}
			if len(dependsOn) > 0 {
				step["depends_on"] = dependsOn
			}
			return step
		}

		// root -> (left, right) -> join (a diamond), then a chain, with the flaky step in it.
		shape := []map[string]any{job("root"), job("left", "root"), job("right", "root"), job("join", "left", "right")}
		before := "join"
		for i := len(shape); i < steps; i++ {
			ref := fmt.Sprintf("s%02d", i)
			step := job(ref, before)
			if i == 10 {
				step["step_type"], step["job_id"] = string(domain.PipelineStepTypeJob), flakyJob
				step["retry_backoff"], step["retry_initial_delay_secs"] = "fixed", 1
			}
			shape = append(shape, step)
			before = ref
		}
		require.Len(t, shape, steps)
		pipelineID := shapePipeline(ctx, t, s, "thirty", shape)
		runID, err := s.TriggerPipeline(ctx, pipelineID, "thirty-1")
		require.NoError(t, err)

		kills := 0
		deadline := time.Now().Add(window)
		for next := 0; time.Now().Before(deadline); next++ {
			require.NoError(t, sleepCtx(ctx, time.Second))
			victim := engines[next%2]
			sent, err := victim.TryKill()
			require.NoError(t, err)
			if sent {
				kills++
			}
			ensureRunning(ctx, t, victim)
		}
		ensureRunning(ctx, t, engines...)
		t.Logf("killed %d times", kills)
		require.GreaterOrEqual(t, kills, 10)

		rep, err := s.WaitPipelinesFinished(ctx, map[string]string{"thirty-1": runID}, recoveryBound)
		require.NoError(t, err)
		t.Logf("report: %s", rep)
		// The report checks the shape of the harness pipeline, which this one is not, so only the
		// checks that hold for any pipeline are read.
		assert.Zero(t, rep.Lost(), rep.String())
		assert.Empty(t, rep.NotCompleted, rep.String())
		assert.Empty(t, rep.DuplicateTriggers, rep.String())
		assert.Empty(t, rep.RepeatedStepStarts, "a step started twice")
		assert.Empty(t, rep.StepJobMismatch, rep.String())
		assert.Empty(t, rep.Jobs.Problems(), rep.String())

		status, jobRuns := stepCounts(ctx, t, s, runID)
		require.Len(t, status, steps)
		for ref, state := range status {
			assert.Equal(t, string(domain.StepCompleted), state, "step %s", ref)
			assert.Equal(t, 1, jobRuns[ref], "job runs of step %s", ref)
		}
		assert.Equal(t, 1, countRows(ctx, t, s, `SELECT count(*) FROM runs WHERE kind = 'pipeline'`), "no second pipeline run")
		// Every call of a job run carries one key, and no job run applied its effect twice.
		for _, endpoint := range []*Endpoint{slow, flaky} {
			for key, calls := range ByKey(endpoint.Calls()) {
				for _, call := range calls {
					assert.Equal(t, calls[0].IdempotencyKey, call.IdempotencyKey, "job run %s", key)
				}
			}
			for key, n := range endpoint.Effects() {
				assert.Equal(t, 1, n, "effects for job run %s", key)
			}
		}
		assert.Len(t, slow.Effects(), steps-1, "every step but the retried one is a job run of the slow endpoint")
		assert.Len(t, flaky.Effects(), 1)
		assert.Empty(t, s.Endpoint.Calls(), "no step went to the default endpoint")
	})
}
