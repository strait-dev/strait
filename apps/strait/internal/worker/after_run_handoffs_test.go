package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/domain"
)

// batchCallback stands for pipelines.StepCallback: it takes the runs of a batch
// at once. Each call waits for gate while gate is set, and panicOn makes a batch
// that holds that run panic before it hands anything on.
type batchCallback struct {
	gate    chan struct{}
	panicOn string

	mu      sync.Mutex
	batches [][]string
	alone   []string
	handed  map[string]int
	running atomic.Int64
	most    atomic.Int64
}

func newBatchCallback() *batchCallback { return &batchCallback{handed: map[string]int{}} }

func (b *batchCallback) enter() func() {
	now := b.running.Add(1)
	for {
		seen := b.most.Load()
		if now <= seen || b.most.CompareAndSwap(seen, now) {
			break
		}
	}
	if b.gate != nil {
		<-b.gate
	}
	return func() { b.running.Add(-1) }
}

func (b *batchCallback) OnJobRunsTerminal(_ context.Context, runs []*domain.JobRun) error {
	defer b.enter()()
	ids := make([]string, len(runs))
	for i, run := range runs {
		ids[i] = run.ID
	}
	if slices.Contains(ids, b.panicOn) {
		panic("the batch of " + b.panicOn + " panicked")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.batches = append(b.batches, ids)
	for _, id := range ids {
		b.handed[id]++
	}
	return nil
}

func (b *batchCallback) OnJobRunTerminal(_ context.Context, run *domain.JobRun) error {
	defer b.enter()()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.alone = append(b.alone, run.ID)
	b.handed[run.ID]++
	return nil
}

func (b *batchCallback) snapshot() (batches [][]string, alone []string, handed map[string]int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	handed = make(map[string]int, len(b.handed))
	for id, n := range b.handed {
		handed[id] = n
	}
	return slices.Clone(b.batches), slices.Clone(b.alone), handed
}

func handoffExecutor(t *testing.T, callback PipelineCallback) *Executor {
	t.Helper()
	return newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) {
		c.PipelineCallback = callback
	})
}

// waitHandoffs fails the test when the handoffs given so far are not done in time.
func waitHandoffs(t *testing.T, e *Executor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, e.handoffs.Wait(ctx))
}

func TestPIPE254_FinishedRunsAreHandedOnInBatches(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-254 runs that end while the workers are busy are handed on together, each once", func(t *testing.T) {
		t.Parallel()
		const runs = 40 * afterRunLimit
		callback := newBatchCallback()
		callback.gate = make(chan struct{})
		exec := handoffExecutor(t, callback)

		for i := range runs {
			exec.notifyPipelineCallback(t.Context(), numberedRun(i))
		}
		require.Eventually(t, func() bool { return callback.running.Load() >= 1 }, 5*time.Second, time.Millisecond)
		close(callback.gate)
		waitHandoffs(t, exec)

		batches, alone, handed := callback.snapshot()
		// A worker that finds one run waiting hands it on alone.
		assert.LessOrEqual(t, len(alone), afterRunLimit, "only a worker's first run went alone")
		assert.Len(t, handed, runs)
		for id, n := range handed {
			assert.Equal(t, 1, n, "run %s is handed on once", id)
		}
		assert.Less(t, len(batches), runs/2, "the runs that waited went in batches: %d batches", len(batches))
		for _, batch := range batches {
			assert.LessOrEqual(t, len(batch), handoffBatchLimit)
		}
		assert.LessOrEqual(t, callback.most.Load(), int64(afterRunLimit), "never more workers at once than the limit")
	})

	t.Run("PIPE-254 a run that ends alone is handed on alone at once", func(t *testing.T) {
		t.Parallel()
		callback := newBatchCallback()
		exec := handoffExecutor(t, callback)

		exec.notifyPipelineCallback(t.Context(), numberedRun(1))
		waitHandoffs(t, exec)

		_, alone, handed := callback.snapshot()
		assert.Equal(t, []string{"run-1"}, alone)
		assert.Equal(t, map[string]int{"run-1": 1}, handed)
	})

	t.Run("PIPE-254 the runs of a batch reach a callback without batches one at a time", func(t *testing.T) {
		t.Parallel()
		work := &gatedWork{gate: make(chan struct{})}
		exec := handoffExecutor(t, work)
		const runs = 3 * handoffBatchLimit
		for i := range runs {
			exec.notifyPipelineCallback(t.Context(), numberedRun(i))
		}
		close(work.gate)
		waitHandoffs(t, exec)
		assert.Equal(t, int64(runs), work.done.Load())
	})
}

func TestPIPE255_OneRunDoesNotLoseTheOthersOfItsBatch(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-255 a batch that panics hands each of its runs on alone", func(t *testing.T) {
		t.Parallel()
		const runs = 3 * handoffBatchLimit
		callback := newBatchCallback()
		callback.gate = make(chan struct{})
		callback.panicOn = "run-70"
		exec := handoffExecutor(t, callback)

		for i := range runs {
			exec.notifyPipelineCallback(t.Context(), numberedRun(i))
		}
		close(callback.gate)
		waitHandoffs(t, exec)

		_, alone, handed := callback.snapshot()
		assert.Len(t, handed, runs, "no run is lost")
		for id, n := range handed {
			assert.Equal(t, 1, n, "run %s is handed on once", id)
		}
		assert.Contains(t, alone, "run-70", "the run of the batch that panicked is handed on alone")
		assert.LessOrEqual(t, len(alone), handoffBatchLimit, "only the batch that panicked goes alone")
	})
}

func TestPIPE256_AFullHandoffQueueIsBounded(t *testing.T) {
	t.Parallel()
	hand := func(gate chan struct{}, handed *atomic.Int64) func(context.Context, []*domain.JobRun) {
		return func(_ context.Context, runs []*domain.JobRun) {
			<-gate
			handed.Add(int64(len(runs)))
		}
	}
	// fill takes every worker with a batch held at gate and fills the queue behind them.
	fill := func(t *testing.T, q *handoffQueue, gate chan struct{}, handed *atomic.Int64) int {
		t.Helper()
		// Each run is queued after the workers took the ones before, so each worker
		// holds a batch of one.
		for i := range afterRunLimit {
			require.True(t, q.Add(t.Context(), numberedRun(i), hand(gate, handed)))
			require.Eventually(t, func() bool {
				q.mu.Lock()
				defer q.mu.Unlock()
				return len(q.runs) == 0
			}, 5*time.Second, time.Millisecond)
		}
		for i := range handoffQueueLimit {
			require.True(t, q.Add(t.Context(), numberedRun(afterRunLimit+i), hand(gate, handed)))
		}
		return afterRunLimit + handoffQueueLimit
	}

	t.Run("PIPE-256 a run that finds the queue full waits for room and is queued", func(t *testing.T) {
		t.Parallel()
		var q handoffQueue
		gate := make(chan struct{})
		var handed atomic.Int64
		accepted := fill(t, &q, gate, &handed)

		added := make(chan bool, 1)
		go func() { added <- q.Add(context.Background(), numberedRun(-1), hand(gate, &handed)) }()
		select {
		case <-added:
			t.Fatal("a run was queued past the bound")
		case <-time.After(100 * time.Millisecond):
		}
		close(gate)
		require.True(t, <-added, "the run is queued once a worker takes a batch")
		require.NoError(t, q.Wait(t.Context()))
		assert.Equal(t, int64(accepted+1), handed.Load())
	})

	t.Run("PIPE-256 a run that finds no room in time is left to its timer", func(t *testing.T) {
		t.Parallel()
		var q handoffQueue
		gate := make(chan struct{})
		var handed atomic.Int64
		accepted := fill(t, &q, gate, &handed)

		started := time.Now()
		assert.False(t, q.Add(t.Context(), numberedRun(-1), hand(gate, &handed)))
		assert.GreaterOrEqual(t, time.Since(started), handoffRoomWait, "it waited for room first")

		close(gate)
		require.NoError(t, q.Wait(t.Context()))
		assert.Equal(t, int64(accepted), handed.Load(), "the queued runs are all handed on")
	})

	t.Run("PIPE-256 a handoff that ends a run does not wait for a queue only it can empty", func(t *testing.T) {
		t.Parallel()
		var q handoffQueue
		gate := make(chan struct{})
		var handed atomic.Int64
		fill(t, &q, gate, &handed)

		worker := context.WithValue(t.Context(), handoffWorker{}, true)
		started := time.Now()
		assert.False(t, q.Add(worker, numberedRun(-1), hand(gate, &handed)))
		assert.Less(t, time.Since(started), handoffRoomWait)
		close(gate)
		require.NoError(t, q.Wait(t.Context()))
	})

	t.Run("PIPE-256 the queue holds at most its bytes of results", func(t *testing.T) {
		t.Parallel()
		var q handoffQueue
		gate := make(chan struct{})
		var handed atomic.Int64
		for i := range afterRunLimit {
			require.True(t, q.Add(t.Context(), numberedRun(i), hand(gate, &handed)))
			require.Eventually(t, func() bool {
				q.mu.Lock()
				defer q.mu.Unlock()
				return len(q.runs) == 0
			}, 5*time.Second, time.Millisecond)
		}
		big := func(i int) *domain.JobRun {
			run := numberedRun(i)
			run.Result = json.RawMessage(make([]byte, handoffQueueBytes/4))
			return run
		}
		for i := range 4 {
			require.True(t, q.Add(t.Context(), big(100+i), hand(gate, &handed)))
		}
		worker := context.WithValue(t.Context(), handoffWorker{}, true)
		assert.False(t, q.Add(worker, big(200), hand(gate, &handed)), "a fifth quarter of the bytes does not fit")
		close(gate)
		require.NoError(t, q.Wait(t.Context()))
		assert.Equal(t, int64(afterRunLimit+4), handed.Load())
	})
}

//nolint:paralleltest // looks for the goroutines of the whole process
func TestPIPE254_AnEmptyHandoffQueueHoldsNoGoroutine(t *testing.T) {
	before := goleak.IgnoreCurrent()
	var q handoffQueue
	var handed atomic.Int64
	for i := range 10 * handoffBatchLimit {
		q.Add(t.Context(), numberedRun(i), func(_ context.Context, runs []*domain.JobRun) { handed.Add(int64(len(runs))) })
	}
	require.NoError(t, q.Wait(t.Context()))
	assert.Equal(t, int64(10*handoffBatchLimit), handed.Load())
	requireNoNewGoroutine(t, before)
}
