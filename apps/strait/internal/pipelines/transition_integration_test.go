//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// endStep reports the job run of a running step as ended, the way the worker does.
func (s *timerStack) endStep(ctx context.Context, step *domain.PipelineStepRun, status domain.RunStateName, result json.RawMessage) error {
	return s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
		ID: step.JobRunID, JobID: s.jobID, ProjectID: s.project, PipelineStepRunID: step.ID,
		Status: status, Result: result,
	})
}

func (s *timerStack) jobRuns(t *testing.T, stepRunID string) int {
	t.Helper()
	var n int
	require.NoError(t, s.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM runs WHERE pipeline_step_run_id = $1`, stepRunID).Scan(&n))
	return n
}

func jobStep(ref string, dependsOn ...string) domain.PipelineStep {
	return domain.PipelineStep{StepRef: ref, StepType: domain.PipelineStepTypeJob, DependsOn: dependsOn}
}

// refuseRunsOf makes every insert of a run of jobID fail until the returned
// function is called.
func (s *timerStack) refuseRunsOf(t *testing.T, jobID string) func() {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_run() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'run refused'; END $$`)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_run BEFORE INSERT ON runs
		FOR EACH ROW WHEN (NEW.definition_id = '`+jobID+`') EXECUTE FUNCTION test_refuse_run()`)
	require.NoError(t, err)
	allow := func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_run() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	return allow
}

func TestConform_StepTransition(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-089 two parents that finish together start their dependent once", func(t *testing.T) {
		s := newTimerStack(t)
		for range 20 {
			run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
			left, right := s.step(t, run.ID, "left"), s.step(t, run.ID, "right")

			wg := tasks.New(t)
			for _, parent := range []*domain.PipelineStepRun{left, right} {
				wg.Go(func() { assert.NoError(t, s.endStep(ctx, parent, domain.RunStateCompleted, nil)) })
			}
			start := time.Now()
			wg.Wait()
			assert.Less(t, time.Since(start), 5*time.Second, "neither parent waits out a lease")

			join := s.step(t, run.ID, "join")
			assert.Equal(t, domain.StepRunning, join.Status)
			assert.Equal(t, 2, join.DepsCompleted)
			assert.Equal(t, 1, s.jobRuns(t, join.ID))
		}
	})

	t.Run("PIPE-088 a dependent gets the outputs of the parents that finished before", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "left"), domain.RunStateCompleted, json.RawMessage(`{"n":1}`)))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "right"), domain.RunStateCompleted, json.RawMessage(`{"n":2}`)))

		var payload []byte
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT payload FROM runs WHERE id = $1`, s.step(t, run.ID, "join").JobRunID).Scan(&payload))
		assert.JSONEq(t, `{"parent_outputs":{"left":{"n":1},"right":{"n":2}}}`, string(payload))
	})

	t.Run("PIPE-194 a dependent that cannot start leaves its parent unfinished", func(t *testing.T) {
		s := newTimerStack(t)
		blocked := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
		run := s.run(t, jobStep("first"),
			domain.PipelineStep{StepRef: "next", JobID: blocked, DependsOn: []string{"first"}})
		first := s.step(t, run.ID, "first")

		allow := s.refuseRunsOf(t, blocked)
		require.Error(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))

		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "first").Status, "the completion rolled back")
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepWaiting, next.Status)
		assert.Zero(t, next.DepsCompleted)

		allow()
		require.NoError(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))
		next = s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.Equal(t, 1, s.jobRuns(t, next.ID))
	})

	t.Run("PIPE-194 a repeated report counts the parent once", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
		left := s.step(t, run.ID, "left")
		require.NoError(t, s.endStep(ctx, left, domain.RunStateCompleted, nil))
		require.NoError(t, s.endStep(ctx, left, domain.RunStateCompleted, nil))
		s.callback.OnStepCompleted(ctx, run.ID, left.ID)
		require.NoError(t, s.callback.ReconcilePipelineRun(ctx, run.ID))

		join := s.step(t, run.ID, "join")
		assert.Equal(t, domain.StepWaiting, join.Status)
		assert.Equal(t, 1, join.DepsCompleted)
	})

	t.Run("PIPE-086 a failed parent under continue and a completed parent both count", func(t *testing.T) {
		s := newTimerStack(t)
		flaky := jobStep("flaky")
		flaky.OnFailure = domain.Continue
		run := s.run(t, flaky, jobStep("solid"), jobStep("join", "flaky", "solid"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "flaky"), domain.RunStateFailed, nil))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "solid"), domain.RunStateCompleted, nil))

		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "join").Status)
	})

	t.Run("PIPE-041 a step skipped by its condition counts for its dependents at once", func(t *testing.T) {
		s := newTimerStack(t)
		never := jobStep("never", "first")
		never.Condition = json.RawMessage(`{"type":"step_status","step_ref":"first","status":"failed"}`)
		run := s.run(t, jobStep("first"), never, jobStep("after", "never"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, nil))

		assert.Equal(t, domain.StepSkipped, s.step(t, run.ID, "never").Status)
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "after").Status)
	})

	t.Run("PIPE-076 a step held back by max_parallel_steps starts when a slot frees", func(t *testing.T) {
		s := newTimerStack(t)
		s.maxParallel = 1
		run := s.run(t, jobStep("a"), jobStep("b"))
		a, b := s.step(t, run.ID, "a"), s.step(t, run.ID, "b")
		if a.Status != domain.StepRunning {
			a, b = b, a
		}
		require.Equal(t, domain.StepRunning, a.Status)
		require.Equal(t, domain.StepWaiting, b.Status)

		require.NoError(t, s.endStep(ctx, a, domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, b.StepRef).Status)
	})

	t.Run("PIPE-087 the run closes when its last step finishes", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("last", "first"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "last"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("PIPE-083 a failure that fails the run cancels what is left", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("next", "first"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateFailed, nil))
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "next").Status)
	})
}

// A transition sends the same few statements however many came before it. Queue
// route setup in particular happens once per process: inside the transaction it
// would take the queue's creation lock until commit and serialize every step.
func TestConform_StepTransitionRoundTrips(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-089 a chain step costs at most nine round trips", func(t *testing.T) {
		s := newTimerStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "round-trips"})
		_, callback := newPipelineStack(store.New(pool), q, slog.New(slog.DiscardHandler))
		run := s.run(t, jobStep("a"), jobStep("b", "a"), jobStep("c", "b"))

		trips := make([]int64, 0, 2)
		for _, ref := range []string{"a", "b"} {
			step := s.step(t, run.ID, ref)
			s.completeRun(t, step.JobRunID)
			jobRun, err := s.queries.GetRun(ctx, step.JobRunID)
			require.NoError(t, err)
			counter.Reset()
			require.NoError(t, callback.OnJobRunTerminal(counter.Scope(ctx), jobRun))
			trips = append(trips, counter.Count())
		}

		assert.LessOrEqual(t, trips[1], int64(9), "round trips of the second step: %v", trips)
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "c").Status)
	})

	t.Run("PIPE-087 the last step closes its run in one statement", func(t *testing.T) {
		s := newTimerStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "last-step"})
		_, callback := newPipelineStack(store.New(pool), q, slog.New(slog.DiscardHandler))
		end := func(t *testing.T, step domain.PipelineStep) int64 {
			t.Helper()
			run := s.run(t, step)
			stepRun := s.step(t, run.ID, step.StepRef)
			s.completeRun(t, stepRun.JobRunID)
			jobRun, err := s.queries.GetRun(ctx, stepRun.JobRunID)
			require.NoError(t, err)
			counter.Reset()
			require.NoError(t, callback.OnJobRunTerminal(counter.Scope(ctx), jobRun))
			assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
			return counter.Count()
		}
		tolerant := jobStep("tolerant")
		tolerant.OnFailure = domain.Continue

		// The first end also reads what the process keeps afterwards.
		end(t, jobStep("warm"))
		strict, read := end(t, jobStep("only")), end(t, tolerant)
		assert.Equal(t, read-2, strict, "a run whose steps may fail and go on reads its failed steps and itself first")
	})

	t.Run("PIPE-089 the steps a fan-out holds back are explained in one write", func(t *testing.T) {
		s := newTimerStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "round-trips"})
		_, callback := newPipelineStack(store.New(pool), q, slog.New(slog.DiscardHandler))
		// The default resource class lets 50 steps of one run be running.
		steps := append(make([]domain.PipelineStep, 0, 71), jobStep("root"))
		for i := range 70 {
			steps = append(steps, jobStep(fmt.Sprintf("child%02d", i), "root"))
		}
		run := s.run(t, steps...)
		root := s.step(t, run.ID, "root")
		s.completeRun(t, root.JobRunID)
		jobRun, err := s.queries.GetRun(ctx, root.JobRunID)
		require.NoError(t, err)
		// The queue route is created once per process, not once per transition.
		require.NoError(t, q.PrepareRouteForJob(ctx, &domain.Job{ID: s.jobID, ProjectID: s.project, ExecutionMode: domain.ExecutionModeHTTP}))

		require.NoError(t, callback.OnJobRunTerminal(counter.Scope(ctx), jobRun))

		// 20 steps wait. A write per waiting step would cost 20 more.
		assert.LessOrEqual(t, counter.Count(), int64(11))
		decisions, err := s.queries.ListPipelineStepDecisions(ctx, projectScope(t, s.project), run.ID, "", "resource", 15, nil)
		require.NoError(t, err)
		require.Len(t, decisions, 15)
		last := domain.NewPageCursor(decisions[14].CreatedAt, decisions[14].ID)
		rest, err := s.queries.ListPipelineStepDecisions(ctx, projectScope(t, s.project), run.ID, "", "resource", 15, &last)
		require.NoError(t, err)
		assert.Len(t, rest, 5, "paging by creation time loses none of the 20")
		assert.Equal(t, "blocked by resource_class quota", rest[0].Explanation)
	})
}

// oneConnection is a stack over a pool of one connection whose queue has created
// no route yet, as a process that has just started.
type oneConnection struct {
	engine   *pipelines.PipelineEngine
	callback *pipelines.StepCallback
	driver   *pipelines.TimerDriver
}

func newOneConnection(t *testing.T, s *timerStack) oneConnection {
	t.Helper()
	config := s.db.Pool.Config().Copy()
	config.MaxConns, config.MinConns = 1, 0
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	queries, logger := store.New(pool), slog.New(slog.DiscardHandler)
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "one-conn"})
	engine, callback := newPipelineStack(queries, q, logger)
	return oneConnection{
		engine: engine, callback: callback,
		driver: pipelines.NewTimerDriver(queries, callback, config.ConnString(), logger),
	}
}

// A transaction that waited for a second connection would stall the pool it
// shares with every other one, which may be waiting for a row it holds.
func TestConform_StepTransitionUsesOneConnection(t *testing.T) {
	bounded := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancel)
		return ctx
	}

	t.Run("PIPE-199 a new process starts the root steps on a single connection", func(t *testing.T) {
		s := newTimerStack(t)
		first := s.run(t, jobStep("root"))
		one := newOneConnection(t, s)

		run, err := one.engine.TriggerPipeline(bounded(t), first.PipelineID, s.project, nil, domain.TriggerManual, nil, nil)

		require.NoError(t, err)
		root := s.step(t, run.ID, "root")
		assert.Equal(t, domain.StepRunning, root.Status)
		assert.Equal(t, 1, s.jobRuns(t, root.ID))
	})

	for name, children := range map[string]int{
		"PIPE-089 a step starts one child on a single connection":    1,
		"PIPE-089 a step starts two children on a single connection": 2,
	} {
		t.Run(name, func(t *testing.T) {
			s := newTimerStack(t)
			steps := append(make([]domain.PipelineStep, 0, 1+children), jobStep("root"))
			for i := range children {
				steps = append(steps, jobStep(fmt.Sprintf("child%d", i), "root"))
			}
			run := s.run(t, steps...)
			root := s.step(t, run.ID, "root")
			one := newOneConnection(t, s)

			require.NoError(t, one.callback.OnJobRunTerminal(bounded(t), &domain.JobRun{
				ID: root.JobRunID, JobID: s.jobID, ProjectID: s.project, PipelineStepRunID: root.ID,
				Status: domain.RunStateCompleted,
			}))

			child := s.step(t, run.ID, "child0")
			assert.Equal(t, domain.StepRunning, child.Status)
			assert.Equal(t, 1, s.jobRuns(t, child.ID))
		})
	}

	t.Run("PIPE-089 a step starts a sub pipeline's job on a single connection", func(t *testing.T) {
		s := newTimerStack(t)
		child := s.run(t, jobStep("leaf"))
		run := s.run(t, jobStep("root"), domain.PipelineStep{
			StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline,
			SubPipelineID: child.PipelineID, DependsOn: []string{"root"},
		})
		root := s.step(t, run.ID, "root")
		one := newOneConnection(t, s)

		require.NoError(t, one.callback.OnJobRunTerminal(bounded(t), &domain.JobRun{
			ID: root.JobRunID, JobID: s.jobID, ProjectID: s.project, PipelineStepRunID: root.ID,
			Status: domain.RunStateCompleted,
		}))

		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "sub").Status)
		var childRuns, leafRuns int
		require.NoError(t, s.db.Pool.QueryRow(context.Background(), `
			SELECT count(DISTINCT w.id), count(r.id)
			FROM runs w
			JOIN pipeline_step_runs sr ON sr.pipeline_run_id = w.id
			LEFT JOIN runs r ON r.pipeline_step_run_id = sr.id
			WHERE w.kind = 'pipeline' AND w.parent_run_id = $1`, run.ID).Scan(&childRuns, &leafRuns))
		assert.Equal(t, 1, childRuns, "a rolled back attempt leaves no child run")
		assert.Equal(t, 1, leafRuns)
	})

	t.Run("DUR-007 a timer batch starts a step on a single connection", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t,
			domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600},
			jobStep("next", "nap"))
		_, err := s.db.Pool.Exec(context.Background(), `UPDATE timers SET fire_at = now() WHERE kind = $1`, store.TimerSleep)
		require.NoError(t, err)
		one := newOneConnection(t, s)

		taken, err := one.driver.FireDue(bounded(t))

		require.NoError(t, err)
		assert.Equal(t, 1, taken)
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.Equal(t, 1, s.jobRuns(t, next.ID))
		assert.Empty(t, s.timers(t)[store.TimerSleep])
	})
}
