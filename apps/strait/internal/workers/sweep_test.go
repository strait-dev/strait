package workers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestConnectedWorkerRefs_IncludesAllConnectedWorkers_WRK073(t *testing.T) {
	t.Parallel()

	registry := NewConnectionRegistry()
	active := &ConnectedWorker{
		WorkerID:       "worker-active",
		ProjectID:      "project-1",
		APIKeyID:       "key-active",
		Queues:         []string{"default"},
		SlotsTotal:     1,
		SlotsAvailable: 1,
		Status:         "active",
		SendCh:         make(chan *workerv1.ServerMessage, 1),
		revokeCh:       make(chan struct{}),
	}
	draining := &ConnectedWorker{
		WorkerID:       "worker-draining",
		ProjectID:      "project-1",
		APIKeyID:       "key-draining",
		Queues:         []string{"default"},
		SlotsTotal:     1,
		SlotsAvailable: 1,
		Status:         "draining",
		SendCh:         make(chan *workerv1.ServerMessage, 1),
		revokeCh:       make(chan struct{}),
	}
	require.NoError(t, registry.Register(active))
	require.NoError(t, registry.Register(draining))

	refs := connectedWorkerRefs(registry)
	require.Len(t,

		refs, 2)

	got := map[store.ActiveWorkerRef]bool{}
	for _, ref := range refs {
		got[ref] = true
	}
	require.False(
		t,
		!got[store.ActiveWorkerRef{
			WorkerID:  "worker-active",
			ProjectID: "project-1",
		}] ||
			!got[store.ActiveWorkerRef{WorkerID: "worker-draining", ProjectID: "project-1"}])
}

// connectedOnlyQueries answers as the store does: it leaves the workers it is told are connected alone.
type connectedOnlyQueries struct {
	*fakeSweepQueries

	stale     []store.ActiveWorkerRef
	recovered []store.ActiveWorkerRef
	evicted   []store.ActiveWorkerRef
}

func (q *connectedOnlyQueries) RecoverStaleWorkerTasksExceptRefs(_ context.Context, _ time.Duration, _ string, connected []store.ActiveWorkerRef) (store.LostWorkerTasks, error) {
	q.recovered = q.lost(connected)
	return store.LostWorkerTasks{}, nil
}

func (q *connectedOnlyQueries) EvictStaleWorkersExceptRefs(_ context.Context, _ time.Duration, connected []store.ActiveWorkerRef) (int64, error) {
	q.evicted = q.lost(connected)
	return int64(len(q.evicted)), nil
}

func (q *connectedOnlyQueries) lost(connected []store.ActiveWorkerRef) []store.ActiveWorkerRef {
	return lo.Without(q.stale, connected...)
}

func TestSweepOnce_WRK073_LeavesTheWorkersOfItsOwnStreamsAlone(t *testing.T) {
	t.Parallel()

	registry := NewConnectionRegistry()
	require.NoError(t, registry.Register(makeWorker("connected", "project-1", "key-1", []string{"q"}, 1)))
	connected := store.ActiveWorkerRef{WorkerID: "connected", ProjectID: "project-1"}
	// The same id in another project is another worker.
	lost := []store.ActiveWorkerRef{{WorkerID: "lost", ProjectID: "project-1"}, {WorkerID: "connected", ProjectID: "project-2"}}
	queries := &connectedOnlyQueries{fakeSweepQueries: &fakeSweepQueries{}, stale: append(lost[:2:2], connected)}

	sweepOnce(t.Context(), registry, queries, 5*time.Minute, &fakeReadyRunQueue{})

	require.Equal(t, lost, queries.recovered)
	require.Equal(t, lost, queries.evicted)
	require.Len(t, registry.Snapshot(), 1)
}

func TestSweepOnce_RecoversRequeuesEvictsAndDeletes_WRK072(t *testing.T) {
	t.Parallel()

	registry := NewConnectionRegistry()
	require.NoError(t, registry.Register(&ConnectedWorker{
		WorkerID:       "worker-active",
		ProjectID:      "project-1",
		APIKeyID:       "key-active",
		Queues:         []string{"default"},
		SlotsTotal:     1,
		SlotsAvailable: 1,
		SendCh:         make(chan *workerv1.ServerMessage, 1),
		revokeCh:       make(chan struct{}),
	}))

	queries := &fakeSweepQueries{
		recoveredRunIDs: []string{"run-queued", "run-executing"},
		recoveredCount:  2,
		evictedCount:    3,
		deletedCount:    4,
		runsByID: map[string]*domain.JobRun{
			"run-queued":    {ID: "run-queued", ProjectID: "project-1", Status: domain.RunStateQueued},
			"run-executing": {ID: "run-executing", ProjectID: "project-1", Status: domain.RunStateRunning},
		},
	}
	readyQueue := &fakeReadyRunQueue{}

	sweepOnce(context.Background(), registry, queries, 5*time.Minute, readyQueue)

	require.Len(t, queries.recoverActiveWorkers, 1)
	require.Equal(t, store.ActiveWorkerRef{WorkerID: "worker-active", ProjectID: "project-1"}, queries.recoverActiveWorkers[0])
	require.Equal(t, queries.recoverActiveWorkers, queries.evictActiveWorkers)
	require.Equal(t, lostWorkerTaskReason, queries.recoverReason)
	require.Equal(t, int64(3), queries.evictedCount)
	require.Equal(t, int64(4), queries.deletedCount)
	require.Equal(t, []string{"run-queued"}, readyQueue.enqueuedRunIDs)
	require.Equal(t, 5*time.Minute, queries.recoverSilent)
	require.Equal(t, staleOfflineWorkerDeleteAfter, queries.deleteUnseen)
}

func TestSweepOnce_RecoverErrorSkipsEvictAndDelete_WRK074(t *testing.T) {
	t.Parallel()

	queries := &fakeSweepQueries{recoverErr: errors.New("recover failed")}

	sweepOnce(context.Background(), nil, queries, time.Minute, &fakeReadyRunQueue{})

	require.Equal(t, 1, queries.recoverCalls)
	require.Zero(t, queries.evictCalls)
	require.Zero(t, queries.deleteCalls)
}

func TestSweepOnce_EvictErrorSkipsDelete(t *testing.T) {
	t.Parallel()

	queries := &fakeSweepQueries{evictErr: errors.New("evict failed")}

	sweepOnce(context.Background(), nil, queries, time.Minute, &fakeReadyRunQueue{})

	require.Equal(t, 1, queries.recoverCalls)
	require.Equal(t, 1, queries.evictCalls)
	require.Zero(t, queries.deleteCalls)
}

func TestRecoverLateResults_HandlesNilFinalizer(t *testing.T) {
	t.Parallel()

	queries := &fakeSweepQueries{claimedTasks: []domain.WorkerTask{{ID: "task-1"}}}

	RecoverLateResults(context.Background(), queries, nil, 0)

	require.Zero(t, queries.claimCalls)
}

func TestRecoverLateResults_ResetsMalformedResult(t *testing.T) {
	t.Parallel()

	queries := &fakeSweepQueries{
		claimedTasks: []domain.WorkerTask{{ID: "task-malformed", RunID: "run-1"}},
	}

	RecoverLateResults(context.Background(), queries, func() WorkerRunResultFinalizer {
		return &fakeWorkerRunResultFinalizer{}
	}, 0)

	require.Equal(t, []string{"task-malformed"}, queries.resetTaskIDs)
	require.Empty(t, queries.updatedTaskStatuses)
}

func TestRecoverLateResults_ResetsFinalizerError(t *testing.T) {
	t.Parallel()

	queries := &fakeSweepQueries{
		claimedTasks: []domain.WorkerTask{{
			ID:    "task-finalize",
			RunID: "run-finalize",
			Result: &domain.WorkerTaskResult{
				Status: "success",
				Output: json.RawMessage(`{"ok":true}`),
			},
		}},
	}

	RecoverLateResults(context.Background(), queries, func() WorkerRunResultFinalizer {
		return &fakeWorkerRunResultFinalizer{err: errors.New("finalize failed")}
	}, 0)

	require.Equal(t, []string{"task-finalize"}, queries.resetTaskIDs)
	require.Empty(t, queries.updatedTaskStatuses)
}

func TestRecoverLateResults_UpdatesRecoveredTaskStatus(t *testing.T) {
	t.Parallel()

	queries := &fakeSweepQueries{
		claimedTasks: []domain.WorkerTask{{
			ID:    "task-complete",
			RunID: "run-complete",
			Result: &domain.WorkerTaskResult{
				Status: "success",
				Output: json.RawMessage(`{"ok":true}`),
			},
		}},
	}
	finalizer := &fakeWorkerRunResultFinalizer{status: domain.WorkerTaskStatusCompleted}

	RecoverLateResults(context.Background(), queries, func() WorkerRunResultFinalizer {
		return finalizer
	}, 0)

	require.Equal(t, []finalizedRun{{
		runID:  "run-complete",
		status: "success",
		output: json.RawMessage(`{"ok":true}`),
	}}, finalizer.finalized)
	require.Equal(t, map[string]domain.WorkerTaskStatus{
		"task-complete": domain.WorkerTaskStatusCompleted,
	}, queries.updatedTaskStatuses)
	require.Empty(t, queries.resetTaskIDs)
}

type fakeSweepQueries struct {
	claimedTasks []domain.WorkerTask
	claimErr     error
	claimCalls   int
	claimLimit   int

	resetTaskIDs []string
	resetErr     error

	updatedTaskStatuses map[string]domain.WorkerTaskStatus
	updateErr           error

	recoveredRunIDs []string

	recoveredCount       int64
	recoverErr           error
	recoverCalls         int
	recoverSilent        time.Duration
	recoverReason        string
	recoverActiveWorkers []store.ActiveWorkerRef

	evictedCount       int64
	evictErr           error
	evictCalls         int
	evictActiveWorkers []store.ActiveWorkerRef

	deletedCount int64
	deleteErr    error
	deleteCalls  int
	deleteUnseen time.Duration

	runsByID map[string]*domain.JobRun
}

func (f *fakeSweepQueries) ClaimRecoverableWorkerTaskResults(_ context.Context, _ time.Duration, limit int) ([]domain.WorkerTask, error) {
	f.claimCalls++
	f.claimLimit = limit
	return f.claimedTasks, f.claimErr
}

func (f *fakeSweepQueries) ResetWorkerTaskFinalizingToResultReceived(_ context.Context, taskID string) error {
	f.resetTaskIDs = append(f.resetTaskIDs, taskID)
	return f.resetErr
}

func (f *fakeSweepQueries) UpdateWorkerTaskStatus(_ context.Context, taskID string, status domain.WorkerTaskStatus) error {
	if f.updatedTaskStatuses == nil {
		f.updatedTaskStatuses = map[string]domain.WorkerTaskStatus{}
	}
	f.updatedTaskStatuses[taskID] = status
	return f.updateErr
}

func (f *fakeSweepQueries) RecoverStaleWorkerTasksExceptRefs(_ context.Context, silent time.Duration, reason string, activeWorkers []store.ActiveWorkerRef) (store.LostWorkerTasks, error) {
	f.recoverCalls++
	f.recoverSilent = silent
	f.recoverReason = reason
	f.recoverActiveWorkers = append([]store.ActiveWorkerRef(nil), activeWorkers...)
	return store.LostWorkerTasks{Tasks: f.recoveredCount, RequeuedRunIDs: f.recoveredRunIDs}, f.recoverErr
}

func (f *fakeSweepQueries) EvictStaleWorkersExceptRefs(_ context.Context, _ time.Duration, activeWorkers []store.ActiveWorkerRef) (int64, error) {
	f.evictCalls++
	f.evictActiveWorkers = append([]store.ActiveWorkerRef(nil), activeWorkers...)
	return f.evictedCount, f.evictErr
}

func (f *fakeSweepQueries) DeleteStaleOfflineWorkers(_ context.Context, unseen time.Duration) (int64, error) {
	f.deleteCalls++
	f.deleteUnseen = unseen
	return f.deletedCount, f.deleteErr
}

func (f *fakeSweepQueries) GetRunsByIDs(_ context.Context, ids []string) (map[string]*domain.JobRun, error) {
	out := make(map[string]*domain.JobRun, len(ids))
	for _, id := range ids {
		if run := f.runsByID[id]; run != nil {
			out[id] = run
		}
	}
	return out, nil
}

type fakeReadyRunQueue struct {
	enqueuedRunIDs []string
	err            error
}

func (f *fakeReadyRunQueue) EnqueueExisting(_ context.Context, run *domain.JobRun) error {
	f.enqueuedRunIDs = append(f.enqueuedRunIDs, run.ID)
	return f.err
}

type finalizedRun struct {
	runID        string
	status       string
	errorMessage string
	output       json.RawMessage
}

type fakeWorkerRunResultFinalizer struct {
	status    domain.WorkerTaskStatus
	err       error
	finalized []finalizedRun
}

func (f *fakeWorkerRunResultFinalizer) FinalizeWorkerRunResult(_ context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	f.finalized = append(f.finalized, finalizedRun{
		runID:        task.RunID,
		status:       string(result.Status),
		errorMessage: result.Error,
		output:       append(json.RawMessage(nil), result.Output...),
	})
	if f.err != nil {
		return "", f.err
	}
	return f.status, nil
}

// blockingSweepQueries holds one statement of the sweep until its context ends, as a row lock held
// by a stalled writer does.
type blockingSweepQueries struct {
	*fakeSweepQueries

	blockClaim, blockRecover bool
}

func (b *blockingSweepQueries) ClaimRecoverableWorkerTaskResults(ctx context.Context, waited time.Duration, limit int) ([]domain.WorkerTask, error) {
	if b.blockClaim {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return b.fakeSweepQueries.ClaimRecoverableWorkerTaskResults(ctx, waited, limit)
}

func (b *blockingSweepQueries) RecoverStaleWorkerTasksExceptRefs(ctx context.Context, silent time.Duration, reason string, workers []store.ActiveWorkerRef) (store.LostWorkerTasks, error) {
	if b.blockRecover {
		<-ctx.Done()
		return store.LostWorkerTasks{}, ctx.Err()
	}
	return b.fakeSweepQueries.RecoverStaleWorkerTasksExceptRefs(ctx, silent, reason, workers)
}

// TestDUR329_ASweepStatementThatWaitsOnALockHasADeadline pins that the claim and the recovery of
// the sweep wait for the rows another writer holds, so one held row must not stall the sweep loop,
// and with it the recovery of every other worker's tasks, for as long as the holder lives.
//
//nolint:paralleltest // overrides the package variable sweepStatementTimeout.
func TestDUR329_ASweepStatementThatWaitsOnALockHasADeadline(t *testing.T) {
	prev := sweepStatementTimeout
	sweepStatementTimeout = 50 * time.Millisecond
	t.Cleanup(func() { sweepStatementTimeout = prev })

	for name, pass := range map[string]func(){
		"DUR-329 the result claim": func() {
			q := &blockingSweepQueries{fakeSweepQueries: &fakeSweepQueries{}, blockClaim: true}
			RecoverLateResults(context.Background(), q, func() WorkerRunResultFinalizer { return nopFinalizer{} }, 0)
		},
		"DUR-329 the task recovery": func() {
			q := &blockingSweepQueries{fakeSweepQueries: &fakeSweepQueries{}, blockRecover: true}
			sweepOnce(context.Background(), NewConnectionRegistry(), q, time.Minute, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			done := make(chan struct{})
			go func() {
				pass()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("the sweep waited on a held row with no deadline")
			}
		})
	}
}

type nopFinalizer struct{}

func (nopFinalizer) FinalizeWorkerRunResult(context.Context, domain.WorkerTask, workertask.Result) (domain.WorkerTaskStatus, error) {
	return domain.WorkerTaskStatusFinalizing, nil
}
