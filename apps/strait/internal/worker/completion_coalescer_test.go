package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// fakeMover records the batches it is given. A run id in refused gets that row
// error; one in poisoned fails every batch that holds it.
type fakeMover struct {
	refused  map[string]error
	poisoned map[string]error
	hold     chan struct{}
	holdBusy chan struct{} // holds the write of the run named busyRun

	mu      sync.Mutex
	batches [][]string
}

const busyRun = "run-busy"

// keepBusy puts one write under way, so that the completions that follow wait for each other.
// release lets it finish. It must run inside a synctest bubble.
func keepBusy(t *testing.T, c *completionCoalescer, mover *fakeMover) (release func()) {
	t.Helper()
	mover.holdBusy = make(chan struct{})
	wg := tasks.New(t)
	wg.Go(func() { assert.NoError(t, c.submit(context.Background(), store.RunMove{RunID: busyRun})) })
	synctest.Wait()
	return func() {
		close(mover.holdBusy)
		wg.Wait()
	}
}

func (m *fakeMover) MoveRuns(_ context.Context, moves []store.RunMove) ([]error, error) {
	if len(moves) == 1 && moves[0].RunID == busyRun {
		<-m.holdBusy
		return make([]error, 1), nil
	}
	if m.hold != nil {
		<-m.hold
	}
	ids := make([]string, len(moves))
	for i := range moves {
		ids[i] = moves[i].RunID
	}
	slices.Sort(ids)
	m.mu.Lock()
	m.batches = append(m.batches, ids)
	m.mu.Unlock()

	results := make([]error, len(moves))
	for i := range moves {
		if err := m.poisoned[moves[i].RunID]; err != nil {
			return nil, err
		}
		results[i] = m.refused[moves[i].RunID]
	}
	return results, nil
}

func (m *fakeMover) sizes() []int {
	m.mu.Lock()
	defer m.mu.Unlock()
	sizes := make([]int, len(m.batches))
	for i, batch := range m.batches {
		sizes[i] = len(batch)
	}
	return sizes
}

// submitAll submits one move per id at once and returns each caller's result.
func submitAll(tb testing.TB, c *completionCoalescer, ids ...string) []error {
	tb.Helper()
	results := make([]error, len(ids))
	wg := tasks.New(tb)
	for i, id := range ids {
		wg.Go(func() { results[i] = c.submit(context.Background(), store.RunMove{RunID: id}) })
	}
	wg.Wait()
	return results
}

func runIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("run-%03d", i)
	}
	return ids
}

func TestCompletionCoalescer(t *testing.T) {
	t.Parallel()

	t.Run("a completion with no write under way is written at once", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{}
			c := newCompletionCoalescer(mover, time.Hour, nil)

			start := time.Now()
			require.NoError(t, c.submit(context.Background(), store.RunMove{RunID: "run-000"}))
			require.NoError(t, c.submit(context.Background(), store.RunMove{RunID: "run-001"}))

			assert.Zero(t, time.Since(start))
			assert.Equal(t, []int{1, 1}, mover.sizes())
		})
	})

	t.Run("RUNS-092 completions inside one window share a batch and each caller gets its own result", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{refused: map[string]error{"run-001": store.ErrRunConflict}}
			c := newCompletionCoalescer(mover, 2*time.Millisecond, nil)
			release := keepBusy(t, c, mover)
			defer release()

			start := time.Now()
			results := submitAll(t, c, runIDs(3)...)

			assert.Equal(t, 2*time.Millisecond, time.Since(start), "a batch waits one window")
			assert.Equal(t, []int{3}, mover.sizes())
			require.NoError(t, results[0])
			require.ErrorIs(t, results[1], store.ErrRunConflict)
			assert.NoError(t, results[2])
		})
	})

	t.Run("a full batch is flushed before its window ends", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{}
			c := newCompletionCoalescer(mover, time.Hour, nil)
			release := keepBusy(t, c, mover)
			defer release()

			start := time.Now()
			results := submitAll(t, c, runIDs(completionBatchMax)...)

			assert.Zero(t, time.Since(start))
			assert.Equal(t, []int{completionBatchMax}, mover.sizes())
			require.NoError(t, errors.Join(results...))
		})
	})

	t.Run("a window of zero flushes each completion on its own at once", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{}
			c := newCompletionCoalescer(mover, 0, nil)

			start := time.Now()
			results := submitAll(t, c, runIDs(3)...)

			assert.Zero(t, time.Since(start))
			assert.Equal(t, []int{1, 1, 1}, mover.sizes())
			require.NoError(t, errors.Join(results...))
		})
	})

	t.Run("a batch the database refuses is applied one at a time so only the bad completion fails", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			bad := &pgconn.PgError{Code: "22P05", Message: "unsupported Unicode escape sequence"}
			mover := &fakeMover{poisoned: map[string]error{"run-001": bad}}
			c := newCompletionCoalescer(mover, time.Millisecond, nil)
			release := keepBusy(t, c, mover)
			defer release()

			results := submitAll(t, c, runIDs(3)...)

			require.NoError(t, results[0])
			require.ErrorIs(t, results[1], bad)
			require.NoError(t, results[2])
			assert.Equal(t, []int{3, 1, 1, 1}, mover.sizes())
		})
	})

	t.Run("a transient batch failure reaches every caller to be retried", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			deadlock := &pgconn.PgError{Code: "40P01"}
			mover := &fakeMover{poisoned: map[string]error{"run-001": deadlock}}
			c := newCompletionCoalescer(mover, time.Millisecond, nil)
			release := keepBusy(t, c, mover)
			defer release()

			results := submitAll(t, c, runIDs(3)...)

			for _, err := range results {
				require.ErrorIs(t, err, deadlock)
				assert.True(t, isRetryableTerminalCompletionError(err))
			}
			assert.Equal(t, []int{3}, mover.sizes())
		})
	})

	t.Run("DUR-022 drain flushes what is pending at once and returns after it is written", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{}
			c := newCompletionCoalescer(mover, time.Hour, nil)
			release := keepBusy(t, c, mover)
			var submitted error
			answered := false
			wg := tasks.New(t)
			wg.Go(func() {
				submitted = c.submit(context.Background(), store.RunMove{RunID: "run-000"})
				answered = true
			})
			synctest.Wait()
			require.False(t, answered, "held for its window")

			start := time.Now()
			drained := false
			wg.Go(func() {
				assert.NoError(t, c.drain(context.Background()))
				drained = true
			})
			synctest.Wait()
			assert.True(t, answered, "drain cuts the window")
			require.False(t, drained, "drain waits for the write in flight")

			release()
			wg.Wait()

			assert.Zero(t, time.Since(start))
			require.NoError(t, submitted)
			assert.Equal(t, []int{1}, mover.sizes())

			// A completion that arrives during shutdown is written without a window.
			require.NoError(t, errors.Join(submitAll(t, c, "run-late", "run-later")...))
			assert.Zero(t, time.Since(start))
			require.NoError(t, c.drain(context.Background()))
		})
	})

	t.Run("DUR-022 drain gives up with its context and the completion is still written", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{hold: make(chan struct{})}
			c := newCompletionCoalescer(mover, time.Hour, nil)
			var submitted error
			wg := tasks.New(t)
			wg.Go(func() { submitted = c.submit(context.Background(), store.RunMove{RunID: "run-000"}) })
			synctest.Wait()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			require.ErrorIs(t, c.drain(ctx), context.DeadlineExceeded)

			close(mover.hold)
			wg.Wait()
			require.NoError(t, submitted)
		})
	})

	t.Run("a caller canceled before it submits is not queued, and after it submits it learns the result", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &fakeMover{}
			c := newCompletionCoalescer(mover, time.Millisecond, nil)
			release := keepBusy(t, c, mover)
			defer release()
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			require.ErrorIs(t, c.submit(ctx, store.RunMove{RunID: "run-000"}), context.Canceled)
			assert.Empty(t, mover.sizes())

			ctx, cancel = context.WithCancel(context.Background())
			var submitted error
			wg := tasks.New(t)
			wg.Go(func() { submitted = c.submit(ctx, store.RunMove{RunID: "run-001"}) })
			synctest.Wait()
			cancel()
			wg.Wait()

			require.NoError(t, submitted, "the write happened, so the caller is told it did")
			assert.Equal(t, []int{1}, mover.sizes())
		})
	})

	t.Run("a flush that panics still answers the callers waiting on it", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mover := &panicMover{busy: make(chan struct{})}
			c := newCompletionCoalescer(mover, time.Millisecond, nil)
			busy := tasks.New(t)
			busy.Go(func() { assert.NoError(t, c.submit(context.Background(), store.RunMove{RunID: busyRun})) })
			synctest.Wait()
			results := make([]error, 2)
			panics := 0
			var mu sync.Mutex
			wg := tasks.New(t)
			for i := range results {
				wg.Go(func() {
					defer func() {
						if recover() != nil {
							mu.Lock()
							panics++
							mu.Unlock()
						}
					}()
					results[i] = c.submit(context.Background(), store.RunMove{RunID: runIDs(2)[i]})
				})
			}
			wg.Wait()

			assert.Equal(t, 1, panics, "the leader carries the panic")
			assert.Contains(t, results, errCompletionNotWritten)
			close(mover.busy)
			busy.Wait()
			assert.NoError(t, c.drain(context.Background()))
		})
	})
}

func TestExecutorShutdown_WritesHeldCompletions(t *testing.T) {
	t.Parallel()

	t.Run("DUR-022 a drain writes a completion the coalescer holds before it waits for the pool", func(t *testing.T) {
		t.Parallel()
		completions := &fakeCompletionStore{holdBusy: make(chan struct{})}
		exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)
		exec.completions = newCompletionCoalescer(completions, time.Hour, nil)
		// Releases the held completion when the test fails, so cleanup does not wait out the window.
		t.Cleanup(func() { _ = exec.completions.drain(context.Background()) })
		run := &domain.JobRun{ProjectID: testProjectID, ID: "run-shutdown", JobID: "job-shutdown", Status: domain.RunStateRunning}
		job := &domain.Job{ID: run.JobID}
		wg := tasks.New(t)
		wg.Go(func() {
			assert.NoError(t, exec.completions.submit(context.Background(), store.RunMove{RunID: busyRun}))
		})
		require.Eventually(t, func() bool { return completions.holding.Load() }, 5*time.Second, time.Millisecond)
		defer wg.Wait()

		finished := make(chan error, 1)
		exec.pool.Submit(context.Background(), func() {
			finished <- exec.completeRunWithWebhook(context.Background(), run, job, domain.RunStateCompleted, &store.RunFields{})
		})
		require.Eventually(t, func() bool {
			exec.completions.mu.Lock()
			defer exec.completions.mu.Unlock()
			return len(exec.completions.open) > 0
		}, 5*time.Second, time.Millisecond, "the completion is held for its window")
		require.Empty(t, completions.written())

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		time.AfterFunc(20*time.Millisecond, func() { close(completions.holdBusy) })
		poolErr, err := exec.Drain(ctx)

		require.NoError(t, poolErr, "the pool drains because the completion its task waits on is written")
		require.NoError(t, err)
		require.Len(t, completions.written(), 2, "both are written by the time the drain returns")
		assert.NoError(t, <-finished)
	})
}

// contextMover holds the write of busyRun and keeps the runs and the context of the others.
type contextMover struct {
	busy chan struct{}

	mu     sync.Mutex
	writes []contextWrite
}

type contextWrite struct {
	ctx  context.Context //nolint:containedctx // what the test looks at
	runs []string
}

func (m *contextMover) MoveRuns(ctx context.Context, moves []store.RunMove) ([]error, error) {
	if moves[0].RunID == busyRun {
		<-m.busy
		return make([]error, len(moves)), nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	write := contextWrite{ctx: ctx}
	for i := range moves {
		write.runs = append(write.runs, moves[i].RunID)
	}
	m.writes = append(m.writes, write)
	return make([]error, len(moves)), nil
}

// A follower must not be written in a transaction that belongs to the leader, nor with a reach
// that its own context does not have: a move names no project, so the scope of the write is what
// keeps a worker session from the runs of another project.
func TestCompletionCoalescer_BatchesShareAScopeAndNoTransaction(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		mover := &contextMover{busy: make(chan struct{})}
		c := newCompletionCoalescer(mover, time.Millisecond, nil)
		wg := tasks.New(t)
		submit := func(ctx context.Context, run string) {
			wg.Go(func() { assert.NoError(t, c.submit(ctx, store.RunMove{RunID: run})) })
			synctest.Wait()
		}
		background := context.Background()
		session := store.ProjectScopedContext(background, testProjectID)
		executor := store.PlatformContext(background, store.PlatformExecutor)
		submit(background, busyRun)
		submit(store.ContextWithTx(session, &callerTx{}), "session-1")
		submit(store.ContextWithTx(executor, &callerTx{}), "executor-1")
		submit(store.ProjectScopedContext(background, "another-project"), "other-1")
		submit(session, "session-2")
		submit(executor, "executor-2")
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		close(mover.busy)
		wg.Wait()

		written := map[string]completionScope{}
		for _, write := range mover.writes {
			_, inTx := store.TxFromContext(write.ctx)
			assert.False(t, inTx, "the write of %v is a transaction of its own", write.runs)
			written[strings.Join(write.runs, " ")] = completionScopeOf(write.ctx)
		}
		assert.Equal(t, map[string]completionScope{
			"session-1 session-2":   {project: testProjectID},
			"executor-1 executor-2": {platform: "executor"},
			"other-1":               {project: "another-project"},
		}, written)
	})
}

type callerTx struct{ pgx.Tx }

// panicMover holds the write of busyRun and panics on any other.
type panicMover struct{ busy chan struct{} }

func (m *panicMover) MoveRuns(_ context.Context, moves []store.RunMove) ([]error, error) {
	if moves[0].RunID == busyRun {
		<-m.busy
		return make([]error, 1), nil
	}
	panic("boom")
}
