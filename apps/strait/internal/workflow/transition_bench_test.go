//go:build integration

package workflow_test

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"

	"github.com/stretchr/testify/require"
)

// stepBench drives workflow runs the way the engine does: a job run ends in the
// database, then the workflow callback runs. Only the callback's statements are
// counted.
type stepBench struct {
	db       *testutil.TestDB
	setup    *store.Queries
	counter  *testutil.RoundTrips
	engine   *workflow.WorkflowEngine
	callback *workflow.StepCallback
	advance  func(context.Context) error
	project  string
	jobID    string
}

func newStepBench(b *testing.B) *stepBench {
	b.Helper()
	ctx := context.Background()
	db := workflowTestDB(b)
	require.NoError(b, db.CleanTables(ctx))

	counter := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := db.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)

	h := &stepBench{db: db, setup: store.New(db.Pool), counter: counter, project: testutil.ID("step-bench")}
	require.NoError(b, h.setup.CreateProject(ctx, &domain.Project{ID: h.project, OrgID: testutil.ID("step-bench-org"), Name: "bench"}))
	h.jobID = testutil.MustCreateJob(b, ctx, h.setup, &testutil.JobOpts{ProjectID: &h.project}).ID

	queries := store.New(pool)
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "step-bench"})
	logger := slog.New(slog.DiscardHandler)
	h.engine, h.callback, h.advance = newWorkflowStack(queries, q, logger)
	return h
}

// define creates a pipeline of job steps. deps maps each step ref to the refs it
// needs, in the order of refs.
func (h *stepBench) define(b *testing.B, refs []string, deps map[string][]string) string {
	b.Helper()
	ctx := context.Background()
	wf := testutil.MustCreateWorkflow(b, ctx, h.setup, &testutil.WorkflowOpts{ProjectID: &h.project})
	for _, ref := range refs {
		testutil.MustCreateWorkflowStep(b, ctx, h.setup, wf.ID, &testutil.WorkflowStepOpts{
			JobID: &h.jobID, StepRef: &ref, DependsOn: deps[ref],
		})
	}
	require.NoError(b, h.setup.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
	return wf.ID
}

func (h *stepBench) trigger(b *testing.B, workflowID string) string {
	b.Helper()
	run, err := h.engine.TriggerWorkflow(context.Background(), workflowID, h.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(b, err)
	return run.ID
}

func (h *stepBench) jobRunID(b *testing.B, workflowRunID, ref string) (string, bool) {
	b.Helper()
	var id *string
	require.NoError(b, h.db.Pool.QueryRow(context.Background(),
		`SELECT job_run_id::text FROM workflow_step_runs WHERE workflow_run_id = $1 AND step_ref = $2`,
		workflowRunID, ref).Scan(&id))
	if id == nil {
		return "", false
	}
	return *id, true
}

// endJobRun ends a step's job run and returns it as the worker hands it to the
// callback.
func (h *stepBench) endJobRun(b *testing.B, workflowRunID, ref string) *domain.JobRun {
	b.Helper()
	ctx := context.Background()
	id, ok := h.jobRunID(b, workflowRunID, ref)
	require.True(b, ok, "step %s has no job run", ref)
	require.NoError(b, h.setup.UpdateRunStatus(ctx, id, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
	require.NoError(b, h.setup.UpdateRunStatus(ctx, id, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()}))
	run, err := h.setup.GetRun(ctx, id)
	require.NoError(b, err)
	return run
}

// finish runs the workflow side of one step's end and reports how long it took.
func (h *stepBench) finish(b *testing.B, run *domain.JobRun) time.Duration {
	b.Helper()
	ctx := h.counter.Scope(context.Background())
	start := time.Now()
	require.NoError(b, h.callback.OnJobRunTerminal(ctx, run))
	require.NoError(b, h.advance(ctx))
	return time.Since(start)
}

func (h *stepBench) requireCompleted(b *testing.B, workflowRunID string) {
	b.Helper()
	run, err := h.setup.GetWorkflowRun(context.Background(), workflowRunID)
	require.NoError(b, err)
	require.Equal(b, domain.WfStatusCompleted, run.Status)
}

func chainRefs(n int) ([]string, map[string][]string) {
	refs := make([]string, n)
	deps := map[string][]string{}
	for i := range refs {
		refs[i] = "s" + strconv.Itoa(i)
		if i > 0 {
			deps[refs[i]] = []string{refs[i-1]}
		}
	}
	return refs, deps
}

// BenchmarkStepChain finishes every step of a 200-step chain.
func BenchmarkStepChain(b *testing.B) {
	const steps = 200
	h := newStepBench(b)
	refs, deps := chainRefs(steps)
	workflowID := h.define(b, refs, deps)

	var spent time.Duration
	var trips int64
	for b.Loop() {
		runID := h.trigger(b, workflowID)
		h.counter.Reset()
		for _, ref := range refs {
			spent += h.finish(b, h.endJobRun(b, runID, ref))
		}
		trips += h.counter.Count()
		h.requireCompleted(b, runID)
	}
	b.ReportMetric(float64(trips)/float64(b.N*steps), "rt/step")
	b.ReportMetric(float64(spent.Microseconds())/1000/float64(b.N*steps), "ms/step")
}

// BenchmarkStepFanOut finishes a root with 1000 children, then the children,
// which a last step joins. rt/fanout is the root's end; rt/child is each child's.
func BenchmarkStepFanOut(b *testing.B) {
	const width = 1000
	h := newStepBench(b)
	refs := append(make([]string, 0, width+2), "root")
	deps := map[string][]string{}
	children := make([]string, width)
	for i := range children {
		children[i] = fmt.Sprintf("c%04d", i)
		deps[children[i]] = []string{"root"}
	}
	refs = append(refs, children...)
	refs = append(refs, "join")
	deps["join"] = children
	workflowID := h.define(b, refs, deps)

	var rootTime, childTime time.Duration
	var rootTrips, childTrips int64
	for b.Loop() {
		runID := h.trigger(b, workflowID)
		root := h.endJobRun(b, runID, "root")
		h.counter.Reset()
		rootTime += h.finish(b, root)
		rootTrips += h.counter.Count()

		// The default resource class lets 50 steps of a run be running, so each
		// child's end also starts the next one.
		for _, ref := range children {
			run := h.endJobRun(b, runID, ref)
			h.counter.Reset()
			childTime += h.finish(b, run)
			childTrips += h.counter.Count()
		}
		h.finish(b, h.endJobRun(b, runID, "join"))
		h.requireCompleted(b, runID)
	}
	b.ReportMetric(float64(rootTrips)/float64(b.N), "rt/fanout")
	b.ReportMetric(float64(rootTime.Microseconds())/1000/float64(b.N), "ms/fanout")
	b.ReportMetric(float64(childTrips)/float64(b.N*width), "rt/child")
	b.ReportMetric(float64(childTime.Microseconds())/1000/float64(b.N*width), "ms/child")
}

// BenchmarkStepLatency is the time from a step's end to its child's job run
// being there, with whatever the engine runs in the background running.
func BenchmarkStepLatency(b *testing.B) {
	const steps = 20
	h := newStepBench(b)
	refs, deps := chainRefs(steps)
	workflowID := h.define(b, refs, deps)
	stop := startBenchBackground(h)
	defer stop()

	var latencies []time.Duration
	for b.Loop() {
		runID := h.trigger(b, workflowID)
		for i, ref := range refs[:steps-1] {
			run := h.endJobRun(b, runID, ref)
			start := time.Now()
			require.NoError(b, h.callback.OnJobRunTerminal(context.Background(), run))
			for {
				if _, ok := h.jobRunID(b, runID, refs[i+1]); ok {
					break
				}
				require.Less(b, time.Since(start), 10*time.Second, "child of %s never started", ref)
				time.Sleep(time.Millisecond)
			}
			latencies = append(latencies, time.Since(start))
		}
	}
	reportLatency(b, latencies)
}
