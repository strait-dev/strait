//go:build integration

package worker_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
	"strait/internal/workers"
)

// answeredClaim is a run of a pipeline step that one engine claimed and gave to a worker, whose answer
// a gateway stored before that engine could apply it. Another engine sweeps.
type answeredClaim struct {
	t             *testing.T
	env           *testutil.TestEnv
	st            *store.Queries
	q             *queue.PgQueQueue
	engine        *worker.Executor
	projectID     string
	pipelineRunID string
	run           domain.JobRun
	taskID        string
}

func newAnsweredClaim(t *testing.T, status, errorMessage string, output []byte) *answeredClaim {
	t.Helper()
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	f := &answeredClaim{t: t, env: env, st: store.New(env.DB.Pool), q: newWorkerQueue(t, env), projectID: testutil.ID("project-worker-claim")}
	f.engine = newExecutorWithQueue(t, env, f.q, nil, 1, loopbackHTTPClient(), time.Hour, 1)

	job := mustCreateWorkerModeJob(t, ctx, f.st, f.projectID)
	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: f.projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: job.Queue}
	require.NoError(t, f.q.Enqueue(ctx, run))
	wf := testutil.MustCreatePipeline(t, ctx, f.st, &testutil.PipelineOpts{ProjectID: &f.projectID})
	step := testutil.MustCreatePipelineStep(t, ctx, f.st, wf.ID, &testutil.PipelineStepOpts{JobID: &job.ID})
	f.pipelineRunID = testutil.MustCreatePipelineRun(t, ctx, f.st, wf.ID, &testutil.PipelineRunOpts{ProjectID: &f.projectID}).ID
	testutil.MustCreatePipelineStepRun(t, ctx, f.st, f.pipelineRunID, step.ID, &testutil.PipelineStepRunOpts{JobRunID: &run.ID})

	f.run = f.claim()
	f.taskID = newID()
	require.NoError(t, f.st.RegisterWorker(ctx, &domain.Worker{
		ID: "worker-1", ProjectID: f.projectID, QueueName: job.Queue, Queues: []string{job.Queue}, Hostname: "host",
		SlotsTotal: 1, Status: domain.WorkerStatusActive,
	}))
	require.NoError(t, f.st.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: f.taskID, WorkerID: "worker-1", RunID: run.ID, ProjectID: f.projectID, Attempt: f.run.Attempt,
		Status: domain.WorkerTaskStatusAssigned, EngineID: "engine-that-died", Delivered: true,
		Call: &domain.WorkerCall{JobSlug: job.Slug, Queue: job.Queue, Claim: f.run.ClaimGeneration},
	}))
	receipt, err := f.st.RecordWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: f.taskID, WorkerID: "worker-1", ProjectID: f.projectID, RunID: run.ID, Attempt: f.run.Attempt,
		Status: status, Error: errorMessage, Output: output, DurationMS: 1,
	})
	require.NoError(t, err)
	require.True(t, receipt.Stored)
	return f
}

// claim gives the run to an engine, as its poll does.
func (f *answeredClaim) claim() domain.JobRun {
	f.t.Helper()
	ctx := context.Background()
	var claimed []domain.JobRun
	require.Eventually(f.t, func() bool {
		var err error
		claimed, err = f.q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{ProjectID: f.projectID, QueueName: "default"}})
		return err == nil && len(claimed) == 1
	}, 20*time.Second, 20*time.Millisecond, "the run was not claimed")
	return claimed[0]
}

// pauseAndResume takes the run from its claim without spending the attempt and claims it again.
func (f *answeredClaim) pauseAndResume() domain.JobRun {
	f.t.Helper()
	ctx := context.Background()
	paused, err := f.st.MarkJobRunsPausedByPipelineRun(ctx, f.pipelineRunID)
	require.NoError(f.t, err)
	require.EqualValues(f.t, 1, paused)
	_, err = f.q.RequeuePausedJobRuns(ctx, f.pipelineRunID)
	require.NoError(f.t, err)
	again := f.claim()
	require.Equal(f.t, f.run.Attempt, again.Attempt, "a pause spends no attempt")
	require.Greater(f.t, again.ClaimGeneration, f.run.ClaimGeneration)
	return again
}

func (f *answeredClaim) sweep() {
	f.t.Helper()
	workers.RecoverLateResults(context.Background(), f.st, func() workers.WorkerRunResultFinalizer { return f.engine }, -time.Minute)
}

func (f *answeredClaim) current() *domain.JobRun {
	f.t.Helper()
	run, err := f.st.GetRun(context.Background(), f.run.ID)
	require.NoError(f.t, err)
	return run
}

func (f *answeredClaim) taskStatus() domain.WorkerTaskStatus {
	f.t.Helper()
	task, err := f.st.GetWorkerTask(context.Background(), f.taskID)
	require.NoError(f.t, err)
	return task.Status
}

// ignored returns the assignments whose answers the run's timeline says were ignored.
func (f *answeredClaim) ignored() []string {
	f.t.Helper()
	rows, err := f.env.DB.Pool.Query(context.Background(),
		`SELECT data ->> 'assignment_id' FROM run_events WHERE run_id = $1 AND type = 'worker_result_ignored' AND level = 'warn'
		   AND (data ->> 'attempt')::int = $2`, f.run.ID, f.run.Attempt)
	require.NoError(f.t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(f.t, err)
	return ids
}

func (f *answeredClaim) move(from, to domain.RunStateName, fields map[string]any) {
	f.t.Helper()
	require.NoError(f.t, f.st.UpdateRunStatus(context.Background(), f.run.ID, from, to, fields))
}

func TestIntegration_WorkerAnswerOfAnEarlierClaim(t *testing.T) {
	ctx := context.Background()
	answers := []struct {
		name, status, errorMessage string
		output                     []byte
		closed                     domain.WorkerTaskStatus
	}{
		{name: "success", status: "success", output: json.RawMessage(`{"from":"the first claim"}`), closed: domain.WorkerTaskStatusCompleted},
		{name: "failure", status: "failed", errorMessage: "boom", closed: domain.WorkerTaskStatusFailed},
	}
	for _, answer := range answers {
		t.Run("SDK-078 a "+answer.name+" of a claim that a pause ended does not move the run the next claim works on", func(t *testing.T) {
			f := newAnsweredClaim(t, answer.status, answer.errorMessage, answer.output)
			f.pauseAndResume()

			f.sweep()

			run := f.current()
			assert.Equal(t, domain.RunStateRunning, run.Status)
			assert.Equal(t, f.run.Attempt, run.Attempt)
			assert.Empty(t, run.Result)
			assert.Empty(t, run.Error)
			assert.Equal(t, answer.closed, f.taskStatus())
			assert.Equal(t, []string{f.taskID}, f.ignored())
		})

		t.Run("a "+answer.name+" that still holds the run moves it, and one swept again is not called ignored", func(t *testing.T) {
			f := newAnsweredClaim(t, answer.status, answer.errorMessage, answer.output)

			f.sweep()

			want := domain.RunStateCompleted
			if answer.status != "success" {
				want = domain.RunStateQueued
			}
			assert.Equal(t, want, f.current().Status)
			assert.Equal(t, answer.closed, f.taskStatus())

			// An engine that died between the move and the close of the task leaves the answer open.
			_, err := f.env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET status = 'result_received', finished_at = NULL WHERE id = $1`, f.taskID)
			require.NoError(t, err)
			f.sweep()
			assert.Equal(t, want, f.current().Status)
			assert.Equal(t, answer.closed, f.taskStatus())
			assert.Empty(t, f.ignored())
		})
	}

	t.Run("WRK-224 an answer of an attempt that was given up is closed and told once", func(t *testing.T) {
		f := newAnsweredClaim(t, "success", "", []byte(`{}`))
		f.move(domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": f.run.Attempt + 1, "error": "worker lost"})

		f.sweep()
		_, err := f.env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET status = 'result_received', finished_at = NULL WHERE id = $1`, f.taskID)
		require.NoError(t, err)
		f.sweep()

		run := f.current()
		assert.Equal(t, domain.RunStateQueued, run.Status)
		assert.Equal(t, f.run.Attempt+1, run.Attempt)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, f.taskStatus())
		assert.Equal(t, []string{f.taskID}, f.ignored())
	})

	t.Run("an answer to a claim that put its run into waiting is closed without an event", func(t *testing.T) {
		f := newAnsweredClaim(t, "success", "", []byte(`{}`))
		f.move(domain.RunStateRunning, domain.RunStateWaiting, nil)

		f.sweep()

		assert.Equal(t, domain.RunStateWaiting, f.current().Status)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, f.taskStatus())
		assert.Empty(t, f.ignored())
	})

	t.Run("RUNS-275 WRK-087 an answer that came after a cancel is kept beside the attempt it answers", func(t *testing.T) {
		f := newAnsweredClaim(t, "success", "", []byte(`{"from":"attempt 1"}`))
		f.move(domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": f.run.Attempt + 1})
		require.NoError(t, f.q.EnqueueExisting(ctx, f.current()))
		second := f.claim()
		require.Equal(t, f.run.Attempt+1, second.Attempt)
		f.move(domain.RunStateRunning, domain.RunStateCanceled, nil)

		f.sweep()

		late := map[int]string{}
		rows, err := f.env.DB.Pool.Query(ctx, `SELECT attempt_number, COALESCE(late_result ->> 'result', '') FROM run_attempts WHERE run_id = $1`, f.run.ID)
		require.NoError(t, err)
		var attempt int
		var result string
		_, err = pgx.ForEachRow(rows, []any{&attempt, &result}, func() error {
			late[attempt] = result
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, map[int]string{f.run.Attempt: `{"from": "attempt 1"}`, second.Attempt: ""}, late)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, f.taskStatus())
	})

	t.Run("WRK-082 an output the server refused ends the run on its first attempt", func(t *testing.T) {
		const refusal = "the output has 1048577 bytes and the largest a result carries is 1048576"
		f := newAnsweredClaim(t, string(workertask.StatusRefused), refusal, nil)

		f.sweep()

		run := f.current()
		assert.True(t, run.Status.IsTerminal(), "the run is %s", run.Status)
		assert.NotEqual(t, domain.RunStateCompleted, run.Status)
		assert.Equal(t, f.run.Attempt, run.Attempt)
		assert.Equal(t, domain.FailureReasonNonRetryable, run.FailureReason)
		assert.Equal(t, refusal, run.Error)
		assert.Equal(t, domain.WorkerTaskStatusFailed, f.taskStatus())
	})

	t.Run("an answer whose run was deleted is closed", func(t *testing.T) {
		f := newAnsweredClaim(t, "success", "", []byte(`{}`))
		_, err := f.env.DB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, f.run.ID)
		require.NoError(t, err)

		f.sweep()

		assert.Equal(t, domain.WorkerTaskStatusCompleted, f.taskStatus())
	})

	t.Run("an answer stored by a version that kept no claim is judged by its attempt", func(t *testing.T) {
		f := newAnsweredClaim(t, "success", "", []byte(`{"ok":true}`))
		_, err := f.env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET call = NULL WHERE id = $1`, f.taskID)
		require.NoError(t, err)

		f.sweep()

		assert.Equal(t, domain.RunStateCompleted, f.current().Status)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, f.taskStatus())
	})
}
