package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/queue"
)

type fakeReadyRunRepairer struct {
	repaired  int64
	err       error
	calls     atomic.Int32
	lastLimit atomic.Int64

	released     int64
	releaseErr   error
	releaseCalls atomic.Int32

	gateErr   error
	gateCalls atomic.Int32
}

func (f *fakeReadyRunRepairer) ReleaseGatedRuns(context.Context) (int64, error) {
	f.gateCalls.Add(1)
	return 0, f.gateErr
}

func (f *fakeReadyRunRepairer) ReleaseParkedRuns(context.Context, int) (int64, error) {
	f.releaseCalls.Add(1)
	return f.released, f.releaseErr
}

func (f *fakeReadyRunRepairer) ReconcileReadyRuns(_ context.Context, limit int) (int64, error) {
	f.calls.Add(1)
	f.lastLimit.Store(int64(limit))
	return f.repaired, f.err
}

func TestReadyRunReconciler_Defaults(t *testing.T) {
	t.Parallel()
	r := NewReadyRunReconciler(&fakeReadyRunRepairer{}, 0, 0)

	require.Equal(t, DefaultReadyRunReconcileInterval, r.interval)
	require.Equal(t, 1000, r.repairMax)
	require.NotNil(t, r.logger)
}

func TestReadyRunReconciler_ReconcileOnceSkipsNilRepairer(t *testing.T) {
	t.Parallel()
	r := NewReadyRunReconciler(nil, time.Second, 10)

	require.NoError(t, r.reconcileOnce(context.Background()))
}

func TestReadyRunReconciler_ReconcileOnceCallsRepairer(t *testing.T) {
	t.Parallel()
	repairer := &fakeReadyRunRepairer{}
	r := NewReadyRunReconciler(repairer, time.Second, 25)

	require.NoError(t, r.reconcileOnce(context.Background()))
	require.EqualValues(t, 1, repairer.calls.Load())
	require.EqualValues(t, 25, repairer.lastLimit.Load())
}

func TestReadyRunReconciler_ReconcileOnceWrapsRepairError(t *testing.T) {
	t.Parallel()
	repairer := &fakeReadyRunRepairer{err: errors.New("repair failed")}
	r := NewReadyRunReconciler(repairer, time.Second, 25)

	err := r.reconcileOnce(context.Background())

	require.Error(t, err)
	require.Contains(t, err.Error(), "reconcile pgque ready runs")
	require.ErrorIs(t, err, repairer.err)
}

func TestReadyRunReconciler_ReconcileOnceLogsRepairedRuns(t *testing.T) {
	t.Parallel()
	var logs lockedTestBuffer
	repairer := &fakeReadyRunRepairer{repaired: 2}
	r := NewReadyRunReconciler(repairer, time.Second, 25)
	r.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

	require.NoError(t, r.reconcileOnce(context.Background()))
	require.True(t, logs.Contains("ready run reconciler: re-emitted pgque ready runs"))
	require.True(t, logs.Contains("count=2"))
}

func TestReadyRunReconciler_ReconcileOnceSkipsZeroRepairLog(t *testing.T) {
	t.Parallel()
	var logs lockedTestBuffer
	r := NewReadyRunReconciler(&fakeReadyRunRepairer{}, time.Second, 25)
	r.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

	require.NoError(t, r.reconcileOnce(context.Background()))
	require.False(t, logs.Contains("ready run reconciler: re-emitted pgque ready runs"))
}

// TestReadyRunReconciler_ReleasesParkedRuns pins RUNS-290 for parked runs: the
// release runs even when resending lost events fails, and both errors surface.
func TestReadyRunReconciler_ReleasesParkedRuns(t *testing.T) {
	t.Parallel()
	var logs lockedTestBuffer
	repairer := &fakeReadyRunRepairer{err: errors.New("repair failed"), releaseErr: errors.New("release failed"), released: 3}
	r := NewReadyRunReconciler(repairer, time.Second, 25)
	r.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))

	err := r.reconcileOnce(context.Background())

	require.ErrorIs(t, err, repairer.err)
	require.ErrorIs(t, err, repairer.releaseErr)
	require.EqualValues(t, 1, repairer.releaseCalls.Load())
	require.True(t, logs.Contains("released parked runs"))
}

func TestReadyRunReconciler_RunLogsRepairError(t *testing.T) {
	t.Parallel()
	var concWG conc.WaitGroup
	defer concWG.Wait()

	var logs lockedTestBuffer
	repairer := &fakeReadyRunRepairer{err: errors.New("repair failed")}
	r := NewReadyRunReconciler(repairer, 5*time.Millisecond, 25)
	r.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		r.Job().Run(ctx)
		close(done)
	})

	require.Eventually(t, func() bool {
		return logs.Contains("scheduler job failed") && logs.Contains("repair failed")
	}, time.Second, time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "ready run reconciler did not stop")
	}
}

// TestReadyRunReconciler_FirstRepairLandsInsideTheDefaultStartDeadline pins
// RUNS-291: a run that lost its ready event is repaired before its default
// start deadline expires it. The shortest default deadline is the job timeout
// floor (1 s) plus the 60 s grace every trigger path adds.
func TestReadyRunReconciler_FirstRepairLandsInsideTheDefaultStartDeadline(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-291 the reconciler repairs a lost ready event well inside the default start deadline", func(t *testing.T) {
		t.Parallel()
		const shortestDefaultStartDeadline = time.Second + 60*time.Second

		// Worst case: the marker turns stale just after a pass, then the next
		// pass runs one interval later.
		worstCaseRepair := queue.ReadyEmitStaleAfter + DefaultReadyRunReconcileInterval

		require.LessOrEqual(t, 2*worstCaseRepair, shortestDefaultStartDeadline,
			"a repair must fit twice inside the shortest default start deadline")
	})
}

func TestReadyRunReconciler_ReleasesGatedRunsWhateverElseFails(t *testing.T) {
	t.Parallel()
	repairer := &fakeReadyRunRepairer{
		err:        errors.New("repair failed"),
		releaseErr: errors.New("release failed"),
		gateErr:    errors.New("gates failed"),
	}
	r := NewReadyRunReconciler(repairer, time.Second, 25)

	err := r.reconcileOnce(context.Background())

	require.EqualValues(t, 1, repairer.gateCalls.Load(), "DISP-121 gates are swept after any failure")
	require.ErrorIs(t, err, repairer.gateErr)
	require.ErrorIs(t, err, repairer.err)
}
