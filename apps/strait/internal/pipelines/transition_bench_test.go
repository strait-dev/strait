//go:build integration

package pipelines_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// stepBench drives pipeline runs the way the engine does: a job run ends in the
// database, then the pipeline callback runs. Only the callback's statements are
// counted.
type stepBench struct {
	db       *testutil.TestDB
	setup    *store.Queries
	counter  *testutil.RoundTrips
	engine   *pipelines.PipelineEngine
	callback *pipelines.StepCallback
	project  string
	jobID    string
}

func newStepBench(b *testing.B) *stepBench {
	b.Helper()
	ctx := context.Background()
	db := pipelineTestDB(b)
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
	h.engine, h.callback = newPipelineStack(queries, q, logger)
	h.warmDependentsCache(b)
	return h
}

// warmDependentsCache runs the job dependency listener the server runs, and ends
// one step so that the job is known to have no dependents. Without it every end
// of a run reads the dependents of its job, which a server does not.
func (h *stepBench) warmDependentsCache(b *testing.B) {
	b.Helper()
	h.callback.WithJobDependentsCache()
	ctx, cancel := context.WithCancel(context.Background())
	wg := tasks.New(b)
	wg.Go(func() { h.callback.ListenForJobDependencies(ctx, h.db.Pool.Config().ConnString()) })
	b.Cleanup(func() { cancel(); wg.Wait() })
	time.Sleep(500 * time.Millisecond)

	pipelineID := h.define(b, []string{"warm"}, nil)
	runID := h.trigger(b, pipelineID)
	h.finish(b, h.endJobRun(b, runID, "warm"))
}

// define creates a pipeline of job steps. deps maps each step ref to the refs it
// needs, in the order of refs.
func (h *stepBench) define(b *testing.B, refs []string, deps map[string][]string) string {
	b.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(b, ctx, h.setup, &testutil.PipelineOpts{ProjectID: &h.project})
	for _, ref := range refs {
		testutil.MustCreatePipelineStep(b, ctx, h.setup, wf.ID, &testutil.PipelineStepOpts{
			JobID: &h.jobID, StepRef: &ref, DependsOn: deps[ref],
		})
	}
	return wf.ID
}

func (h *stepBench) trigger(b *testing.B, pipelineID string) string {
	b.Helper()
	run, err := h.engine.TriggerPipeline(context.Background(), pipelineID, h.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(b, err)
	return run.ID
}

func (h *stepBench) jobRunID(b *testing.B, pipelineRunID, ref string) (string, bool) {
	b.Helper()
	var id *string
	require.NoError(b, h.db.Pool.QueryRow(context.Background(),
		`SELECT job_run_id::text FROM pipeline_step_runs WHERE pipeline_run_id = $1 AND step_ref = $2`,
		pipelineRunID, ref).Scan(&id))
	if id == nil {
		return "", false
	}
	return *id, true
}

// endJobRun ends a step's job run and returns it as the worker hands it to the
// callback.
func (h *stepBench) endJobRun(b *testing.B, pipelineRunID, ref string) *domain.JobRun {
	b.Helper()
	ctx := context.Background()
	id, ok := h.jobRunID(b, pipelineRunID, ref)
	require.True(b, ok, "step %s has no job run", ref)
	require.NoError(b, h.setup.UpdateRunStatus(ctx, id, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
	require.NoError(b, h.setup.UpdateRunStatus(ctx, id, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()}))
	run, err := h.setup.GetRun(ctx, id)
	require.NoError(b, err)
	return run
}

// finish runs the pipeline side of one step's end and reports how long it took.
func (h *stepBench) finish(b *testing.B, run *domain.JobRun) time.Duration {
	b.Helper()
	ctx := h.counter.Scope(context.Background())
	start := time.Now()
	require.NoError(b, h.callback.OnJobRunTerminal(ctx, run))
	return time.Since(start)
}

func (h *stepBench) requireCompleted(b *testing.B, pipelineRunID string) {
	b.Helper()
	run, err := h.setup.GetPipelineRun(context.Background(), pipelineRunID)
	require.NoError(b, err)
	require.Equal(b, domain.WfStatusCompleted, run.Status)
}

func chainRefs(n int) ([]string, map[string][]string) {
	refs := make([]string, n)
	deps := map[string][]string{}
	for i := range refs {
		// Padded, so that the order the steps are defined in is the order of
		// their refs, which is the order first steps start in.
		refs[i] = fmt.Sprintf("s%03d", i)
		if i > 0 {
			deps[refs[i]] = []string{refs[i-1]}
		}
	}
	return refs, deps
}

// tally adds up what the counter saw over many handoffs.
type tally struct{ trips, statements, commits int64 }

func (h *stepBench) take(t *tally) {
	t.trips += h.counter.Count()
	t.statements += h.counter.Statements()
	t.commits += h.counter.Commits()
}

func (t tally) report(b *testing.B, handoffs int, unit string) {
	b.Helper()
	n := float64(handoffs)
	b.ReportMetric(float64(t.trips)/n, "rt/"+unit)
	b.ReportMetric(float64(t.statements)/n, "stmt/"+unit)
	b.ReportMetric(float64(t.commits)/n, "commit/"+unit)
}

// BenchmarkStepChain finishes every step of a 200-step chain.
func BenchmarkStepChain(b *testing.B) {
	const steps = 200
	h := newStepBench(b)
	refs, deps := chainRefs(steps)
	pipelineID := h.define(b, refs, deps)

	var spent time.Duration
	var total tally
	for b.Loop() {
		runID := h.trigger(b, pipelineID)
		for _, ref := range refs {
			run := h.endJobRun(b, runID, ref)
			h.counter.Reset()
			spent += h.finish(b, run)
			h.take(&total)
		}
		h.requireCompleted(b, runID)
	}
	total.report(b, b.N*steps, "step")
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
	pipelineID := h.define(b, refs, deps)

	var rootTime, childTime time.Duration
	var rootTotal, childTotal tally
	for b.Loop() {
		runID := h.trigger(b, pipelineID)
		root := h.endJobRun(b, runID, "root")
		h.counter.Reset()
		rootTime += h.finish(b, root)
		h.take(&rootTotal)

		// The default resource class lets 50 steps of a run be running, so each
		// child's end also starts the next one.
		for _, ref := range children {
			run := h.endJobRun(b, runID, ref)
			h.counter.Reset()
			childTime += h.finish(b, run)
			h.take(&childTotal)
		}
		h.finish(b, h.endJobRun(b, runID, "join"))
		h.requireCompleted(b, runID)
	}
	rootTotal.report(b, b.N, "fanout")
	b.ReportMetric(float64(rootTime.Microseconds())/1000/float64(b.N), "ms/fanout")
	childTotal.report(b, b.N*width, "child")
	b.ReportMetric(float64(childTime.Microseconds())/1000/float64(b.N*width), "ms/child")
}

// BenchmarkStepDiamond finishes the four steps of a diamond: a root, two
// branches and a join that needs both.
func BenchmarkStepDiamond(b *testing.B) {
	h := newStepBench(b)
	refs := []string{"root", "left", "right", "join"}
	pipelineID := h.define(b, refs, map[string][]string{
		"left": {"root"}, "right": {"root"}, "join": {"left", "right"},
	})

	var spent time.Duration
	var total tally
	for b.Loop() {
		runID := h.trigger(b, pipelineID)
		for _, ref := range refs {
			run := h.endJobRun(b, runID, ref)
			h.counter.Reset()
			spent += h.finish(b, run)
			h.take(&total)
		}
		h.requireCompleted(b, runID)
	}
	total.report(b, b.N*len(refs), "step")
	b.ReportMetric(float64(spent.Microseconds())/1000/float64(b.N*len(refs)), "ms/step")
}

// BenchmarkStepFanIn ends the 50 children of a root all at once from 16 callers, as
// workers do, and then the join they all feed. The children of a run end behind one
// another on the lock of their run; grouped records the ends that queued together.
func BenchmarkStepFanIn(b *testing.B) {
	const width, callers = 50, 16
	for _, grouped := range []bool{false, true} {
		name := "alone"
		if grouped {
			name = "grouped"
		}
		b.Run(name, func(b *testing.B) {
			h := newStepBench(b)
			if grouped {
				h.callback.WithHandoffGroups()
			}
			children := make([]string, width)
			refs := append(make([]string, 0, 1+len(children)+1), "root")
			deps := map[string][]string{}
			for i := range children {
				children[i] = fmt.Sprintf("c%03d", i)
				deps[children[i]] = []string{"root"}
			}
			refs = append(refs, children...)
			refs = append(refs, "join")
			deps["join"] = children
			pipelineID := h.define(b, refs, deps)

			var spent time.Duration
			var total tally
			for b.Loop() {
				runID := h.trigger(b, pipelineID)
				h.finish(b, h.endJobRun(b, runID, "root"))
				ended := make([]*domain.JobRun, width)
				for i, ref := range children {
					ended[i] = h.endJobRun(b, runID, ref)
				}
				h.counter.Reset()
				start := time.Now()
				wg := tasks.New(b)
				jobs := make(chan *domain.JobRun, width)
				for range callers {
					wg.Go(func() {
						for run := range jobs {
							h.finish(b, run)
						}
					})
				}
				for _, run := range ended {
					jobs <- run
				}
				close(jobs)
				wg.Wait()
				spent += time.Since(start)
				h.take(&total)
				h.finish(b, h.endJobRun(b, runID, "join"))
				h.requireCompleted(b, runID)
			}
			total.report(b, b.N*width, "child")
			b.ReportMetric(float64(spent.Microseconds())/1000/float64(b.N*width), "ms/child")
		})
	}
}

// BenchmarkStepLatency is the time from a step's end to its child's job run
// being there.
func BenchmarkStepLatency(b *testing.B) {
	const steps = 20
	h := newStepBench(b)
	refs, deps := chainRefs(steps)
	pipelineID := h.define(b, refs, deps)

	var latencies []time.Duration
	for b.Loop() {
		runID := h.trigger(b, pipelineID)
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

// BenchmarkPipelineEndToEnd runs a 100-step pipeline from its trigger to its last
// step's end, as a chain and as 100 steps that need nothing.
func BenchmarkPipelineEndToEnd(b *testing.B) {
	const steps = 100
	chain, chainDeps := chainRefs(steps)
	for _, shape := range []struct {
		name string
		deps map[string][]string
	}{{name: "chain", deps: chainDeps}, {name: "wide"}} {
		b.Run(shape.name, func(b *testing.B) {
			h := newStepBench(b)
			pipelineID := h.define(b, chain, shape.deps)

			var triggering, advancing time.Duration
			var total tally
			for b.Loop() {
				ctx := h.counter.Scope(context.Background())
				h.counter.Reset()
				start := time.Now()
				run, err := h.engine.TriggerPipeline(ctx, pipelineID, h.project, nil, domain.TriggerManual, nil, nil)
				require.NoError(b, err)
				triggering += time.Since(start)
				h.take(&total)
				// The default resource class lets 50 steps of a run be running, so
				// the wide shape starts the other 50 as the first ones end.
				for _, ref := range chain {
					ended := h.endJobRun(b, run.ID, ref)
					h.counter.Reset()
					advancing += h.finish(b, ended)
					h.take(&total)
				}
				h.requireCompleted(b, run.ID)
			}
			total.report(b, b.N, "pipeline")
			b.ReportMetric(float64(triggering.Microseconds())/1000/float64(b.N), "ms/trigger")
			b.ReportMetric(float64((triggering+advancing).Microseconds())/1000/float64(b.N), "ms/pipeline")
		})
	}
}

// BenchmarkReleaseDependents ends a run of a job that 1000 jobs depend on, each
// with one run waiting for it.
func BenchmarkReleaseDependents(b *testing.B) {
	const dependents = 1000
	ctx := context.Background()
	h := newStepBench(b)
	upstream := testutil.MustCreateJob(b, ctx, h.setup, &testutil.JobOpts{ProjectID: &h.project})
	jobs := make([]*domain.Job, dependents)
	for i := range jobs {
		jobs[i] = testutil.MustCreateJob(b, ctx, h.setup, &testutil.JobOpts{ProjectID: &h.project})
		require.NoError(b, h.setup.CreateJobDependency(ctx,
			&domain.JobDependency{JobID: jobs[i].ID, DependsOnJobID: upstream.ID}))
	}
	// The listener releases dependents as each dependency arrives; wait it out so
	// that only the measured call releases the runs.
	time.Sleep(3 * time.Second)

	var spent time.Duration
	var total tally
	for b.Loop() {
		done := testutil.MustCreateRun(b, ctx, h.setup, upstream, &testutil.RunOpts{Status: new(domain.RunStateCompleted)})
		for _, job := range jobs {
			testutil.MustCreateRun(b, ctx, h.setup, job, &testutil.RunOpts{Status: new(domain.RunStateWaiting)})
		}
		h.counter.Reset()
		spent += h.finish(b, done)
		h.take(&total)

		var waiting int
		require.NoError(b, h.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE project_id = $1 AND state = 'waiting'`, h.project).Scan(&waiting))
		require.Zero(b, waiting, "every dependent was released")
	}
	total.report(b, b.N, "release")
	b.ReportMetric(float64(spent.Microseconds())/1000/float64(b.N), "ms/release")
}

// BenchmarkPipelineTrigger starts pipeline runs of 50 steps, of which one is ready. rt/trigger is all
// of a trigger: the reads of the definition, the run with its steps, and the first job run.
func BenchmarkPipelineTrigger(b *testing.B) {
	h := newStepBench(b)
	refs, deps := chainRefs(50)
	pipelineID := h.define(b, refs, deps)
	h.trigger(b, pipelineID)

	var spent time.Duration
	var total tally
	for b.Loop() {
		h.counter.Reset()
		ctx := h.counter.Scope(context.Background())
		start := time.Now()
		_, err := h.engine.TriggerPipeline(ctx, pipelineID, h.project, nil, domain.TriggerManual, nil, nil)
		spent += time.Since(start)
		require.NoError(b, err)
		h.take(&total)
	}
	total.report(b, b.N, "trigger")
	b.ReportMetric(float64(spent.Microseconds())/1000/float64(b.N), "ms/trigger")
}

// BenchmarkStepLast ends the only step of a run, which completes the run.
func BenchmarkStepLast(b *testing.B) {
	h := newStepBench(b)
	pipelineID := h.define(b, []string{"only"}, nil)

	var spent time.Duration
	var total tally
	for b.Loop() {
		runID := h.trigger(b, pipelineID)
		run := h.endJobRun(b, runID, "only")
		h.counter.Reset()
		spent += h.finish(b, run)
		h.take(&total)
	}
	total.report(b, b.N, "step")
	b.ReportMetric(float64(spent.Microseconds())/1000/float64(b.N), "ms/step")
}
