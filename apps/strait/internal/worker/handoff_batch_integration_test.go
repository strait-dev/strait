//go:build integration

package worker_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog/pipetrace"
	"strait/internal/worker"
)

// handoffWidth is how many steps of a fan-in end together.
const handoffWidth = 30

// recordedHandoffs is the step callback of the executor, which notes the size of
// each handoff and, while drop names a job, forgets that job's runs as a killed
// process would.
type recordedHandoffs struct {
	steps *pipelines.StepCallback
	drop  atomic.Value // the job ID whose runs are forgotten, or ""

	mu    sync.Mutex
	sizes []int
}

func (r *recordedHandoffs) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	r.note(1)
	if len(r.kept([]*domain.JobRun{run})) == 0 {
		return nil
	}
	return r.steps.OnJobRunTerminal(ctx, run)
}

func (r *recordedHandoffs) OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error {
	r.note(len(runs))
	return r.steps.OnJobRunsTerminal(ctx, r.kept(runs))
}

func (r *recordedHandoffs) note(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sizes = append(r.sizes, n)
}

func (r *recordedHandoffs) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, size := range r.sizes {
		n += size
	}
	return n
}

func (r *recordedHandoffs) biggest() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Max(append([]int{0}, r.sizes...))
}

func (r *recordedHandoffs) kept(runs []*domain.JobRun) []*domain.JobRun {
	drop, _ := r.drop.Load().(string)
	return slices.DeleteFunc(slices.Clone(runs), func(run *domain.JobRun) bool { return drop != "" && run.JobID == drop })
}

// handoffFanIn is a pipeline of a root, handoffWidth children and a join, each
// role a job of its own, run by an executor whose endpoint holds the calls of
// the children until release.
type handoffFanIn struct {
	env      *testutil.TestEnv
	st       *store.Queries
	project  string
	jobs     map[string]*domain.Job
	pipeline *domain.Pipeline
	engine   *pipelines.PipelineEngine
	steps    *pipelines.StepCallback
	handoffs *recordedHandoffs
	exec     *worker.Executor

	gate     chan struct{}
	children atomic.Int64
}

func newHandoffFanIn(t *testing.T) *handoffFanIn {
	t.Helper()
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	pipetrace.Watch(t, env.DB.Pool)

	f := &handoffFanIn{env: env, st: store.New(env.DB.Pool), project: testutil.ID("project-handoff-" + newID()), gate: make(chan struct{})}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/child") {
			f.children.Add(1)
			select {
			case <-f.gate:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)
	require.NoError(t, f.st.CreateProject(ctx, &domain.Project{ID: f.project, OrgID: testutil.ID("org-handoff"), Name: "handoff"}))

	f.jobs = map[string]*domain.Job{}
	for _, role := range []string{"root", "child", "join"} {
		f.jobs[role] = mustCreateJob(t, ctx, f.st, f.project, srv.URL+"/"+newID()+"/"+role)
	}
	f.pipeline = testutil.MustCreatePipeline(t, ctx, f.st, &testutil.PipelineOpts{ProjectID: &f.project})
	children := make([]string, handoffWidth)
	add := func(ref, role string, dependsOn ...string) {
		require.NoError(t, testutil.AddPipelineStep(ctx, f.st, &domain.PipelineStep{
			PipelineID: f.pipeline.ID, JobID: f.jobs[role].ID, StepRef: ref, StepType: domain.PipelineStepTypeJob, DependsOn: dependsOn,
		}))
	}
	add("root", "root")
	for i := range children {
		children[i] = fmt.Sprintf("c%03d", i)
		add(children[i], "child", "root")
	}
	add("join", "join", children...)

	q := newWorkerQueue(t, env)
	logger := slog.New(slog.DiscardHandler)
	f.engine = pipelines.NewPipelineEngine(f.st, q, logger)
	f.steps = pipelines.NewStepCallback(f.st, f.engine, logger).WithHandoffGroups()
	f.handoffs = &recordedHandoffs{steps: f.steps}
	f.handoffs.drop.Store("")
	pool := worker.NewPool(handoffWidth + 4)
	f.exec = worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: q, Wake: make(chan struct{}, 1), Store: f.st, TxPool: env.DB.Pool,
		HTTPClient: srv.Client(), PollInterval: 50 * time.Millisecond, HeartbeatInterval: time.Second,
		WebhookMaxAttempts: 1, MaxDequeueBatchSize: 10, JWTSigningKey: integrationRunTokenKey,
		PipelineCallback: f.handoffs,
	})
	t.Cleanup(func() {
		f.exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})
	return f
}

// run starts the executor and a run of the pipeline, waits until every child's
// call is held at the endpoint, and releases them together.
func (f *handoffFanIn) run(t *testing.T) *domain.PipelineRun {
	t.Helper()
	ctx := context.Background()
	execCtx, cancel := context.WithCancel(ctx)
	running := tasks.New(t)
	running.Go(func() { f.exec.Run(execCtx) })
	t.Cleanup(func() {
		cancel()
		running.Wait()
		shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		assert.NoError(t, f.exec.Shutdown(shutdown))
	})

	run, err := f.engine.TriggerPipeline(ctx, f.pipeline.ID, f.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return f.children.Load() == handoffWidth }, 30*time.Second, 10*time.Millisecond,
		"every child's call is held")
	close(f.gate)
	return run
}

func (f *handoffFanIn) step(t *testing.T, runID, ref string) (status domain.StepRunStatus, deps int) {
	t.Helper()
	require.NoError(t, f.env.DB.Pool.QueryRow(context.Background(),
		`SELECT status, deps_completed FROM pipeline_step_runs WHERE pipeline_run_id = $1 AND step_ref = $2`, runID, ref).
		Scan(&status, &deps))
	return status, deps
}

func (f *handoffFanIn) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.env.DB.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func (f *handoffFanIn) childrenRecorded(t *testing.T, runID string) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM pipeline_step_runs
		WHERE pipeline_run_id = $1 AND step_ref LIKE 'c%' AND status = 'completed'`, runID)
}

func (f *handoffFanIn) joinRuns(t *testing.T, runID string) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM runs r JOIN pipeline_step_runs s ON s.id = r.pipeline_step_run_id
		WHERE s.pipeline_run_id = $1 AND s.step_ref = 'join'`, runID)
}

func TestPIPE254_ExecutorHandsFinishedStepsOnInBatches(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-254 steps that end together are recorded in batches and the join starts once", func(t *testing.T) {
		f := newHandoffFanIn(t)
		run := f.run(t)

		require.Eventually(t, func() bool {
			var state string
			err := f.env.DB.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, run.ID).Scan(&state)
			return err == nil && state == string(domain.WfStatusCompleted)
		}, 60*time.Second, 50*time.Millisecond, "the pipeline run completes")
		assert.Equal(t, handoffWidth, f.childrenRecorded(t, run.ID))
		_, deps := f.step(t, run.ID, "join")
		assert.Equal(t, handoffWidth, deps, "every child counted on the join once")
		assert.Equal(t, 1, f.joinRuns(t, run.ID), "the join starts once")
		assert.Equal(t, int64(handoffWidth), f.children.Load(), "no child is called twice")
		assert.Greater(t, f.handoffs.biggest(), 1, "the children that ended together were handed on in a batch")
	})
}

func TestPIPE255_ARefusedStepDoesNotHoldItsBatch(t *testing.T) {
	ctx := context.Background()
	f := newHandoffFanIn(t)
	_, err := f.env.DB.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'step refused'; END $$`)
	require.NoError(t, err)
	_, err = f.env.DB.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_handoff BEFORE UPDATE ON pipeline_step_runs
		FOR EACH ROW WHEN (NEW.step_ref = 'c005' AND NEW.status = 'completed') EXECUTE FUNCTION test_refuse_handoff()`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := f.env.DB.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_handoff() CASCADE`)
		assert.NoError(t, err)
	})

	run := f.run(t)

	t.Run("PIPE-255 the other steps of the batch are recorded and the refused one waits for its timer", func(t *testing.T) {
		require.Eventually(t, func() bool { return f.childrenRecorded(t, run.ID) == handoffWidth-1 }, 60*time.Second, 50*time.Millisecond)
		status, _ := f.step(t, run.ID, "c005")
		assert.Equal(t, domain.StepRunning, status, "the refused step changed nothing")
		_, deps := f.step(t, run.ID, "join")
		assert.Equal(t, handoffWidth-1, deps)
		assert.Zero(t, f.joinRuns(t, run.ID), "the join waits for the refused step")
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM timers t JOIN pipeline_step_runs s ON s.id::text = t.subject_id
			WHERE t.kind = $1 AND s.pipeline_run_id = $2`, string(store.TimerStepAdvance), run.ID),
			"only the refused step is left to a step_advance timer")
	})
}

func TestPIPE257_ATimerHandsOnABatchAKillLost(t *testing.T) {
	ctx := context.Background()
	f := newHandoffFanIn(t)
	f.handoffs.drop.Store(f.jobs["child"].ID)
	run := f.run(t)

	t.Run("PIPE-257 the end of each job run left a step_advance timer for its step", func(t *testing.T) {
		require.Eventually(t, func() bool {
			return f.count(t, `SELECT count(*) FROM runs r JOIN pipeline_step_runs s ON s.id = r.pipeline_step_run_id
				WHERE s.pipeline_run_id = $1 AND s.step_ref LIKE 'c%' AND r.state = 'completed'`, run.ID) == handoffWidth
		}, 60*time.Second, 50*time.Millisecond, "every child's job run completed")
		require.Eventually(t, func() bool { return f.handoffs.total() >= 1+handoffWidth }, 30*time.Second, 10*time.Millisecond,
			"every child reached the handoff")
		assert.Zero(t, f.childrenRecorded(t, run.ID), "nothing handed the children on")
		assert.Equal(t, handoffWidth, f.count(t, `SELECT count(*) FROM timers t JOIN pipeline_step_runs s ON s.id::text = t.subject_id
			WHERE t.kind = $1 AND s.pipeline_run_id = $2`, string(store.TimerStepAdvance), run.ID))
	})

	t.Run("PIPE-257 the timers hand the steps on and the join starts once", func(t *testing.T) {
		_, err := f.env.DB.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() WHERE kind = $1`, string(store.TimerStepAdvance))
		require.NoError(t, err)
		driver := pipelines.NewTimerDriver(f.st, f.steps, f.env.DB.Pool.Config().ConnString(), slog.New(slog.DiscardHandler))
		for f.childrenRecorded(t, run.ID) < handoffWidth {
			fired, err := driver.FireDue(ctx)
			require.NoError(t, err)
			require.Positive(t, fired, "a due timer is left")
		}
		_, deps := f.step(t, run.ID, "join")
		assert.Equal(t, handoffWidth, deps, "every child counted on the join once")
		assert.Equal(t, 1, f.joinRuns(t, run.ID), "the join starts once")
		assert.Equal(t, int64(handoffWidth), f.children.Load(), "no child is called twice")
	})
}
