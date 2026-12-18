//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/deadletter"
	"strait/internal/dispatch"
	"strait/internal/domain"
	orcstore "strait/internal/store"
)

// completeRunWithWebhook branching tests.

func TestCompleteRunWithWebhook_NoTxPool_NoWebhook(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0) // txPool is nil by default

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateRunning}
	job := &domain.Job{ID: "job-1", WebhookURL: ""}

	err := exec.completeRunWithWebhook(context.Background(), run, job,
		domain.RunStateCompleted, map[string]any{"result": "ok"})
	require.NoError(
		t, err)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,
		calls[0].to)
}

func TestCompleteRunWithWebhook_NoTxPool_WithWebhook(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0) // txPool is nil

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateRunning}
	job := &domain.Job{ID: "job-1", WebhookURL: "https://example.com/hook"}

	err := exec.completeRunWithWebhook(context.Background(), run, job,
		domain.RunStateCompleted, map[string]any{"result": "ok"})
	require.NoError(
		t, err)

	// Status update happens via plain path (no transaction).
	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	// Webhook is silently skipped (but warning log emitted).
}

// batchedRun returns a running run, its job with a webhook, and a store for its batched move.
func batchedRun() (*domain.JobRun, *domain.Job, *fakeCompletionStore) {
	run := &domain.JobRun{ID: "run-batched", JobID: "job-batched", ProjectID: "project-batched", Status: domain.RunStateRunning, Attempt: 1}
	job := &domain.Job{
		ID:            run.JobID,
		ProjectID:     run.ProjectID,
		EndpointURL:   "https://example.com/run",
		WebhookURL:    "https://example.com/job-webhook",
		WebhookSecret: "whsec",
	}
	return run, job, &fakeCompletionStore{}
}

func TestCompleteRunWithWebhook_Batched(t *testing.T) {
	t.Parallel()

	complete := func(exec *Executor, ctx context.Context, run *domain.JobRun, job *domain.Job) error {
		return exec.completeRunWithWebhook(ctx, run, job, domain.RunStateCompleted,
			map[string]any{"result": json.RawMessage(`{"ok":true}`)})
	}

	t.Run("EVT-137 a job with no webhook URL completes with no delivery", func(t *testing.T) {
		t.Parallel()
		run, job, completions := batchedRun()
		job.WebhookURL = ""
		exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)

		require.NoError(t, complete(exec, context.Background(), run, job))

		moves := completions.written()
		require.Len(t, moves, 1)
		assert.Empty(t, moves[0].Deliveries)
	})

	t.Run("USE-057 a move that wrote the cost leaves nothing for the recorder, and one that did not does", func(t *testing.T) {
		t.Parallel()
		for _, settled := range []bool{true, false} {
			run, job, completions := batchedRun()
			completions.settlesCost = settled
			rec := &fakeRunCostRecorder{}
			exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)
			exec.runCostRecorder = rec

			require.NoError(t, complete(exec, context.Background(), run, job))
			exec.recordTerminalRunCost(context.Background(), job, run)
			require.NoError(t, exec.costRecordWG.Wait(context.Background()))

			if settled {
				assert.Empty(t, rec.snapshot(), "the cost is written")
			} else {
				assert.Len(t, rec.snapshot(), 1, "the debt is the recorder's")
			}
			_, left := exec.costSettled.Load(run.ID)
			assert.False(t, left, "the note is consumed")
		}
	})

	t.Run("USE-057 a worker with no recorder keeps no note of a settled cost", func(t *testing.T) {
		t.Parallel()
		run, job, completions := batchedRun()
		completions.settlesCost = true
		exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)

		require.NoError(t, complete(exec, context.Background(), run, job))

		_, left := exec.costSettled.Load(run.ID)
		assert.False(t, left, "nothing would consume it")
	})

	t.Run("EVT-121 EVT-136 the move carries the claim, the job webhook and the endpoint circuit", func(t *testing.T) {
		t.Parallel()
		run, job, completions := batchedRun()
		plain := &mockExecutorStore{}
		exec := newCompletionTestExecutor(t, plain, completions)

		require.NoError(t, complete(exec, orcstore.WithRunClaim(context.Background(), run.ID, 7), run, job))

		moves := completions.written()
		require.Len(t, moves, 1)
		move := moves[0]
		assert.Equal(t, run.ID, move.RunID)
		assert.Equal(t, domain.RunStateRunning, move.From)
		assert.Equal(t, domain.RunStateCompleted, move.To)
		assert.Equal(t, int64(7), move.Claim)
		assert.Equal(t, dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL), move.ClosedCircuit)
		require.Len(t, move.Deliveries, 1, "the relay writes subscription deliveries")
		assert.Equal(t, "run.completed", move.Deliveries[0].EventType)
		assert.Equal(t, job.WebhookURL, move.Deliveries[0].Delivery.WebhookURL)
		assert.Equal(t, job.WebhookSecret, move.Deliveries[0].Delivery.WebhookSecret)
		assert.Empty(t, plain.statusUpdates(), "the batch is the only write")
	})

	t.Run("a run that left running is reported to the caller and the circuit is recorded again next time", func(t *testing.T) {
		t.Parallel()
		run, job, completions := batchedRun()
		completions.rowErr = orcstore.ErrRunConflict
		exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)

		require.ErrorIs(t, complete(exec, context.Background(), run, job), orcstore.ErrRunConflict)
		completions.rowErr = nil
		require.NoError(t, complete(exec, context.Background(), run, job))

		moves := completions.written()
		require.Len(t, moves, 2)
		assert.NotEmpty(t, moves[1].ClosedCircuit)
	})

	t.Run("a batch write failure is returned", func(t *testing.T) {
		t.Parallel()
		run, job, completions := batchedRun()
		completions.batchErr = errors.New("db write failed")
		exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)

		require.ErrorContains(t, complete(exec, context.Background(), run, job), "db write failed")
	})

	t.Run("nothing is written when the job webhook payload cannot be built", func(t *testing.T) {
		t.Parallel()
		run, job, completions := batchedRun()
		exec := newCompletionTestExecutor(t, &mockExecutorStore{}, completions)
		broken := &domain.JobRun{ID: run.ID, JobID: run.JobID, ProjectID: run.ProjectID, Status: domain.RunStateCompleted, Result: json.RawMessage(`{`)}
		completion := terminalRunCompletion{from: domain.RunStateRunning, to: domain.RunStateCompleted, fields: map[string]any{}, webhookRun: broken, enqueueWebhook: true}

		err := exec.completeRunWithWebhookOnce(context.Background(), run, job, completion)
		require.ErrorContains(t, err, "build run webhook delivery")
		assert.Empty(t, completions.written())
	})
}

func TestCompleteRunWithWebhook_StoreError_Propagated(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			return errors.New("db write failed")
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateRunning}
	job := &domain.Job{ID: "job-1", WebhookURL: ""}

	err := exec.completeRunWithWebhook(context.Background(), run, job,
		domain.RunStateCompleted, map[string]any{})
	require.Error(t,
		err)
	require.Equal(t,
		"db write failed",
		err.Error())
}

func TestCompleteRunWithWebhook_RetryableStoreErrorRetries(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	store := &mockExecutorStore{
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			if attempts.Add(1) < 3 {
				return fmt.Errorf("update run status: %w", retryableCompletionErr{})
			}
			return nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	exec.terminalRetryTimeout = 100 * time.Millisecond
	exec.terminalRetryInitial = time.Millisecond
	exec.terminalRetryMax = time.Millisecond

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateRunning}
	job := &domain.Job{ID: "job-1", WebhookURL: ""}

	err := exec.completeRunWithWebhook(context.Background(), run, job,
		domain.RunStateCompleted, map[string]any{})
	require.NoError(t, err)
	require.EqualValues(t, 3, attempts.Load())
	require.Len(t, store.statusUpdates(), 3)
}

// refusedConnectError is the error pgconn gives for a server that does not listen.
func refusedConnectError(ctx context.Context, t *testing.T) error {
	t.Helper()
	var listener net.ListenConfig
	ln, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	_, err = pgconn.Connect(ctx, "postgres://u:p@"+addr+"/db?sslmode=disable&connect_timeout=2")
	var connectErr *pgconn.ConnectError
	require.ErrorAs(t, err, &connectErr)
	return err
}

func TestCompleteRunKeepsTheResultTheDatabaseDidNotTake(t *testing.T) {
	t.Parallel()

	for name, refusal := range map[string]error{
		"DUR-102 a full disk does not drop the result of a run the endpoint finished":             &pgconn.PgError{Code: "53100"},
		"DUR-074 an exhausted lock table does not drop the result of a run the endpoint finished": &pgconn.PgError{Code: "53200"},
		"DUR-072 a refused connection does not drop the result of a run the endpoint finished":    refusedConnectError(context.Background(), t),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var attempts atomic.Int32
			store := &mockExecutorStore{
				updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
					if attempts.Add(1) == 1 {
						return fmt.Errorf("move runs: %w", refusal)
					}
					return nil
				},
			}
			exec := newSnoozeTestExecutor(t, store, 0)
			exec.terminalRetryTimeout = time.Second
			exec.terminalRetryInitial = time.Millisecond
			exec.terminalRetryMax = time.Millisecond

			run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateRunning}

			err := exec.completeRunWithWebhook(context.Background(), run, &domain.Job{ID: "job-1"},
				domain.RunStateCompleted, map[string]any{})

			require.NoError(t, err)
			assert.EqualValues(t, 2, attempts.Load())
		})
	}
}

func TestCompleteRunWithWebhook_RetryableStoreErrorStopsOnContextCancel(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			return fmt.Errorf("update run status: %w", retryableCompletionErr{})
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	exec.terminalRetryTimeout = time.Second
	exec.terminalRetryInitial = time.Hour
	exec.terminalRetryMax = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateRunning}
	job := &domain.Job{ID: "job-1", WebhookURL: ""}

	err := exec.completeRunWithWebhook(ctx, run, job,
		domain.RunStateCompleted, map[string]any{})
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, store.statusUpdates(), 1)
}

func TestTerminalRunCompletion_CompletedEndpointWebhook(t *testing.T) {
	t.Parallel()

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	result := json.RawMessage(`{"ok":true}`)
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateRunning,
	}
	job := &domain.Job{
		ID:          "job-1",
		ProjectID:   "project-1",
		EndpointURL: "https://example.com/run",
		WebhookURL:  "https://example.com/hook",
	}
	fields := map[string]any{
		"finished_at": finishedAt,
		"result":      result,
	}

	completion := newTerminalRunCompletion(run, job, domain.RunStateCompleted, fields)
	require.Equal(t,
		domain.RunStateRunning,
		completion.
			from,
	)
	require.Equal(t,
		domain.RunStateCompleted,
		completion.
			to,
	)
	require.Equal(t,
		string(result),
		string(completion.
			fields["result"].(json.RawMessage)))
	require.True(t,
		completion.recordEndpointSuccess,
	)
	require.True(t,
		completion.enqueueWebhook,
	)
	require.Equal(t,
		domain.RunStateCompleted,
		completion.
			webhookRun.
			Status)
	require.Equal(t,
		string(result),
		string(completion.
			webhookRun.
			Result,
		))
	require.False(t,
		completion.webhookRun.
			FinishedAt ==
			nil ||
			!completion.
				webhookRun.FinishedAt.
				Equal(finishedAt))
}

func TestTerminalRunCompletion_FailedRunSkipsEndpointSuccess(t *testing.T) {
	t.Parallel()

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateRunning,
	}
	job := &domain.Job{
		ID:          "job-1",
		ProjectID:   "project-1",
		EndpointURL: "https://example.com/run",
	}
	fields := map[string]any{
		"finished_at": finishedAt,
		"error":       "failed",
	}

	completion := newTerminalRunCompletion(run, job, domain.RunStateDeadLetter, fields)
	require.False(t,
		completion.recordEndpointSuccess,
	)
	require.False(t,
		completion.enqueueWebhook,
	)
	require.Equal(t,
		domain.RunStateDeadLetter,
		completion.
			webhookRun.
			Status)
	require.Equal(t,
		"failed", completion.
			webhookRun.
			Error,
	)
	require.False(t,
		completion.webhookRun.
			FinishedAt ==
			nil ||
			!completion.
				webhookRun.FinishedAt.
				Equal(finishedAt))
}

func TestHandleSuccess_EmitsCompletedEvent(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30)

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)

	found := false
	for _, c := range calls {
		if c.to == domain.RunStateCompleted {
			found = true
			break
		}
	}
	require.True(t,
		found)

	events := getEvents()
	require.NotEmpty(t, events)
	require.Equal(t,
		EventCompleted,
		events[0].
			Type)
}

func TestHandleFailure_DeadLetter_AtMaxAttempts(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(3) // At max attempts.
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30) // three attempts at most.
	policy := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	exec.handleFailure(context.Background(), run, job, policy, errors.New("server error"), nil)

	calls := store.statusUpdates()
	found := false
	for _, c := range calls {
		if c.to == domain.RunStateDeadLetter {
			found = true
			break
		}
	}
	require.True(t,
		found)

	events := getEvents()
	foundDL := false
	for _, ev := range events {
		if ev.Type == EventDeadLettered {
			foundDL = true
			break
		}
	}
	require.True(t,
		foundDL)
}

func TestHandleFailure_DLQCapUnderCapDeadLetters(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)
	exec.deadLetterCap = deadletter.NewCap(newFakeDLQStore(), deadletter.Limits{
		MaxPerJob: 10,
		Policy:    deadletter.Reject,
	}, nil)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(3)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30)
	policy := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	require.True(t, exec.handleFailure(context.Background(), run, job, policy, errors.New("server error"), nil))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)
	require.Equal(t, domain.RunStateDeadLetter, calls[len(calls)-1].to)

	events := getEvents()
	require.NotEmpty(t, events)
	require.Equal(t, EventDeadLettered, events[len(events)-1].Type)
}

func TestHandleTimeout_Terminal_AtMaxAttempts(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(3)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30)
	policy := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	exec.handleTimeout(context.Background(), run, job, policy, nil)

	calls := store.statusUpdates()
	found := false
	for _, c := range calls {
		if c.to == domain.RunStateDeadLetter {
			found = true
			break
		}
	}
	require.True(t,
		found)

	events := getEvents()
	foundTO := false
	for _, ev := range events {
		if ev.Type == EventTimedOut {
			foundTO = true
			break
		}
	}
	require.True(t,
		foundTO)
}

// Test helpers.

func newCompletionTestExecutor(t *testing.T, s *mockExecutorStore, completions *fakeCompletionStore) *Executor {
	t.Helper()
	pool := NewPool(4)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey: testRunTokenKey,
		Pool:          pool,
		Queue:         &mockExecQueue{},
		Store:         s,
		PollInterval:  time.Millisecond,
	})
	exec.completions = newCompletionCoalescer(completions, 0, nil)
	return exec
}

// fakeCompletionStore stands for the database behind batched completions.
type fakeCompletionStore struct {
	batchErr error
	rowErr   error
	// settlesCost makes the store answer a move that asks about its cost as the statement does
	// when it leaves no debt.
	settlesCost bool
	holdBusy    chan struct{} // holds the write of the run named busyRun
	holding     atomic.Bool

	mu    sync.Mutex
	moves []orcstore.RunMove
}

func (f *fakeCompletionStore) MoveRuns(_ context.Context, moves []orcstore.RunMove) ([]error, error) {
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	if f.holdBusy != nil && moves[0].RunID == busyRun {
		f.holding.Store(true)
		<-f.holdBusy
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.moves = append(f.moves, moves...)
	if f.settlesCost {
		for i := range moves {
			if moves[i].Charge != nil {
				moves[i].Charge.Settled = true
			}
		}
	}
	results := make([]error, len(moves))
	for i := range results {
		results[i] = f.rowErr
	}
	return results, nil
}

func (f *fakeCompletionStore) written() []orcstore.RunMove {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.moves)
}

type retryableCompletionErr struct{}

func (retryableCompletionErr) Error() string { return "conn closed" }
func (retryableCompletionErr) SafeToRetry() bool {
	return true
}
