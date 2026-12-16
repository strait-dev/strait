package worker

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/domain"
)

// gatedWork stands for the database behind a callback or a cost record: a call
// blocks until the gate opens. It counts the calls that ran and the most at once.
type gatedWork struct {
	gate    chan struct{}
	running atomic.Int64
	most    atomic.Int64
	done    atomic.Int64
}

func (g *gatedWork) OnJobRunTerminal(context.Context, *domain.JobRun) error {
	g.call()
	return nil
}

func (g *gatedWork) RecordRunCost(context.Context, string, string, bool) error {
	g.call()
	return nil
}

func (g *gatedWork) call() {
	now := g.running.Add(1)
	defer g.running.Add(-1)
	for {
		seen := g.most.Load()
		if now <= seen || g.most.CompareAndSwap(seen, now) {
			break
		}
	}
	<-g.gate
	g.done.Add(1)
}

func numberedRun(i int) *domain.JobRun {
	return &domain.JobRun{ID: fmt.Sprintf("run-%d", i), JobID: "job-1", ProjectID: testProjectID}
}

// Every finished run once started a goroutine of its own for its pipeline
// callback and another for its cost, so a burst of them took every connection
// of the pool the claims use.
func TestRUNS400_WorkAfterARunIsBounded(t *testing.T) {
	t.Parallel()
	const runs = 40 * afterRunLimit

	for name, finish := range map[string]func(*Executor, int){
		"RUNS-400 pipeline callbacks": func(e *Executor, i int) { e.notifyPipelineCallback(t.Context(), numberedRun(i)) },
		"RUNS-400 run cost records": func(e *Executor, i int) {
			e.recordTerminalRunCost(t.Context(), testJob("", 1, 5), numberedRun(i))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			work := &gatedWork{gate: make(chan struct{})}
			exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) {
				c.PipelineCallback = work
				c.RunCostRecorder = work
			})

			queued := make(chan struct{})
			go func() {
				defer close(queued)
				for i := range runs {
					finish(exec, i)
				}
			}()
			select {
			case <-queued:
			case <-time.After(5 * time.Second):
				t.Fatal("a run could not finish while the work of earlier runs was blocked")
			}
			// A handoff worker takes up to handoffBatchLimit runs at once, so the queued
			// runs may keep fewer than every worker busy.
			busy := int64(afterRunLimit)
			if strings.Contains(name, "pipeline") {
				busy = int64(min(afterRunLimit, (runs+handoffBatchLimit-1)/handoffBatchLimit))
			}
			require.Eventually(t, func() bool { return work.running.Load() >= busy }, 5*time.Second, time.Millisecond)
			// More than the limit would show up here: every goroutine is ready to run.
			time.Sleep(50 * time.Millisecond)
			assert.LessOrEqual(t, work.most.Load(), int64(afterRunLimit), "never more at once than the limit")

			runCtx, stop := context.WithCancel(t.Context())
			go exec.Run(runCtx)
			require.Eventually(t, func() bool { return exec.runStarted.Load() }, 5*time.Second, time.Millisecond)
			stop()
			drained := make(chan error, 1)
			go func() { drained <- exec.Shutdown(t.Context()) }()
			select {
			case err := <-drained:
				t.Fatalf("the shutdown returned before the queued work ran: %v", err)
			case <-time.After(100 * time.Millisecond):
			}

			close(work.gate)
			select {
			case err := <-drained:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("the shutdown did not return after the work ran")
			}
			assert.Equal(t, int64(runs), work.done.Load(), "nothing is dropped")
			assert.LessOrEqual(t, work.most.Load(), int64(afterRunLimit))
		})
	}
}

// chainingCallback finishes another run from each callback, down to depth.
type chainingCallback struct {
	exec  *Executor
	calls atomic.Int64
}

func (c *chainingCallback) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	c.calls.Add(1)
	if run.Attempt > 0 {
		next := *run
		next.Attempt--
		c.exec.notifyPipelineCallback(ctx, &next)
		c.exec.recordTerminalRunCost(ctx, testJob("", 1, 5), &next)
	}
	return nil
}

func TestRUNS401_ACallbackThatFinishesARunDoesNotDeadlock(t *testing.T) {
	t.Parallel()
	// RUNS-401: with every slot taken by a callback that queues another, a queue
	// that blocked its caller would never empty.
	const roots, depth = 10 * afterRunLimit, 5
	callback := &chainingCallback{}
	costs := &fakeRunCostRecorder{}
	exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) {
		c.PipelineCallback = callback
		c.RunCostRecorder = costs
	})
	callback.exec = exec
	for i := range roots {
		run := numberedRun(i)
		run.Attempt = depth
		exec.notifyPipelineCallback(t.Context(), run)
	}

	waited := make(chan struct{})
	go func() {
		defer close(waited)
		assert.NoError(t, exec.handoffs.Wait(context.Background()))
		assert.NoError(t, exec.costRecordWG.Wait(context.Background()))
	}()
	select {
	case <-waited:
	case <-time.After(10 * time.Second):
		t.Fatal("the callbacks wait for each other")
	}

	assert.Equal(t, int64(roots*(depth+1)), callback.calls.Load())
	assert.Len(t, costs.snapshot(), roots*depth)
}

// panicFor panics for one run and counts the others.
type panicFor struct {
	run  string
	done atomic.Int64
}

func (p *panicFor) OnJobRunTerminal(_ context.Context, run *domain.JobRun) error {
	return p.handle(run.ID)
}

func (p *panicFor) RecordRunCost(_ context.Context, _, runID string, _ bool) error {
	return p.handle(runID)
}

func (p *panicFor) handle(runID string) error {
	if runID == p.run {
		panic("dependency panicked for " + runID)
	}
	p.done.Add(1)
	return nil
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A wait group held the panic until the shutdown, which then waited out its
// whole limit.
//
//nolint:paralleltest // changes the default logger
func TestRUNS402_APanicAfterARunIsLoggedAndEndsNothingElse(t *testing.T) {
	const runs = 3 * afterRunLimit
	for name, finish := range map[string]func(*Executor, int){
		"RUNS-402 pipeline callback": func(e *Executor, i int) { e.notifyPipelineCallback(t.Context(), numberedRun(i)) },
		"RUNS-402 run cost record": func(e *Executor, i int) {
			e.recordTerminalRunCost(t.Context(), testJob("", 1, 5), numberedRun(i))
		},
	} {
		t.Run(name, func(t *testing.T) {
			logs := &lockedBuffer{}
			orig := slog.Default()
			t.Cleanup(func() { slog.SetDefault(orig) })
			slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
			work := &panicFor{run: "run-1"}
			exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) {
				c.PipelineCallback = work
				c.RunCostRecorder = work
			})

			for i := range runs {
				finish(exec, i)
			}
			require.Eventually(t, func() bool { return work.done.Load() == runs-1 }, 5*time.Second, time.Millisecond,
				"the work of the other runs is done")
			require.Eventually(t, func() bool { return strings.Contains(logs.String(), "dependency panicked for run-1") },
				5*time.Second, time.Millisecond, "the panic is logged when it happens")

			assert.Contains(t, logs.String(), "after_run_test.go", "the stack names where the panic began")
			assert.NotPanics(t, func() {
				assert.NoError(t, exec.handoffs.Wait(context.Background()))
				assert.NoError(t, exec.costRecordWG.Wait(context.Background()))
			})
		})
	}
}

//nolint:paralleltest // looks for the goroutines of the whole process
func TestRUNS400_AnEmptyQueueHoldsNoGoroutine(t *testing.T) {
	before := goleak.IgnoreCurrent()
	var work afterRunWork
	var done atomic.Int64
	for range 10 * afterRunLimit {
		work.Go(t.Context(), "test", func() { done.Add(1) })
	}
	require.NoError(t, work.Wait(t.Context()))
	assert.Equal(t, int64(10*afterRunLimit), done.Load())
	requireNoNewGoroutine(t, before)
}
