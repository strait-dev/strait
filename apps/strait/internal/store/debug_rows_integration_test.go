//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func seedDebugCapture(t *testing.T, ctx context.Context, runID string, label string) {
	t.Helper()
	q := mustStore(t)
	require.NoError(t, q.InsertEvent(ctx, &domain.RunEvent{
		RunID: runID, Type: domain.EventType("resource_sample"), Level: "info", Message: label,
		Data: json.RawMessage(`{"memory_mb":128}`),
	}))
	require.NoError(t, q.CreateRunCheckpoint(ctx, &domain.RunCheckpoint{
		RunID: runID, Source: "sdk", State: json.RawMessage(`{"step":"` + label + `"}`),
	}))
	require.NoError(t, q.CreateRunResourceSnapshot(ctx, &domain.RunResourceSnapshot{
		RunID: runID, CPUPercent: 12.5, MemoryMB: 256, MemoryLimitMB: 512,
	}))
}

func TestDBG001_DBG004_DebugModeStoredAndCaptureKeptWhenTurnedOff(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("proj-dbg-1"))
	run := baseRun(job, newID())
	run.DebugMode = true
	require.NoError(t, q.CreateRun(ctx, run))

	t.Run("DBG-001 a run created with debug mode on records it and its capture appears in the bundle", func(t *testing.T) {
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.True(t, got.DebugMode)

		seedDebugCapture(t, ctx, run.ID, "while-on")

		bundle, err := readDebugBundle(ctx, q, scopedProject(run.ProjectID), run.ID)
		require.NoError(t, err)
		assert.True(t, bundle.Run.DebugMode)
		require.Len(t, bundle.Events, 1)
		assert.Equal(t, domain.EventType("resource_sample"), bundle.Events[0].Type)
		require.Len(t, bundle.Checkpoints, 1)
		require.Len(t, bundle.ResourceSnapshots, 1)
	})

	t.Run("DBG-004 turning debug mode off keeps what was captured while it was on", func(t *testing.T) {
		require.NoError(t, q.UpdateRunDebugMode(ctx, scopedProject(run.ProjectID), run.ID, false))

		bundle, err := readDebugBundle(ctx, q, scopedProject(run.ProjectID), run.ID)
		require.NoError(t, err)
		assert.False(t, bundle.Run.DebugMode)
		assert.Len(t, bundle.Events, 1, "earlier events are kept")
		assert.Len(t, bundle.Checkpoints, 1, "earlier checkpoints are kept")
		assert.Len(t, bundle.ResourceSnapshots, 1, "earlier samples are kept")
	})

	t.Run("DBG-004 turning it back on later keeps the earlier capture and adds only new capture", func(t *testing.T) {
		require.NoError(t, q.UpdateRunDebugMode(ctx, scopedProject(run.ProjectID), run.ID, true))
		seedDebugCapture(t, ctx, run.ID, "turned-on-again")

		bundle, err := readDebugBundle(ctx, q, scopedProject(run.ProjectID), run.ID)
		require.NoError(t, err)
		assert.True(t, bundle.Run.DebugMode)
		assert.Len(t, bundle.Events, 2)
		assert.Len(t, bundle.Checkpoints, 2)
		assert.Len(t, bundle.ResourceSnapshots, 2)
	})
}

func TestDBG017_BundleOfWorkerModeRunIncludesReportedSamples(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("proj-dbg-17"))

	t.Run("DBG-017 samples reported by a worker run appear, oldest first", func(t *testing.T) {
		run := baseRun(job, newID())
		run.ExecutionMode = domain.ExecutionModeWorker
		run.DebugMode = true
		require.NoError(t, q.CreateRun(ctx, run))

		for _, cpu := range []float64{10, 55, 90} {
			require.NoError(t, q.CreateRunResourceSnapshot(ctx, &domain.RunResourceSnapshot{
				RunID: run.ID, CPUPercent: cpu, MemoryMB: 200 + cpu, MemoryLimitMB: 1024,
				NetworkRxBytes: int64(cpu) * 1000, NetworkTxBytes: 5,
			}))
		}

		bundle, err := readDebugBundle(ctx, q, scopedProject(run.ProjectID), run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.ExecutionModeWorker, bundle.Run.ExecutionMode)
		require.Len(t, bundle.ResourceSnapshots, 3)
		cpus := make([]float64, 0, 3)
		for i, snap := range bundle.ResourceSnapshots {
			cpus = append(cpus, snap.CPUPercent)
			if i > 0 {
				assert.False(t, snap.CreatedAt.Before(bundle.ResourceSnapshots[i-1].CreatedAt), "oldest first")
			}
			assert.InDelta(t, 1024, snap.MemoryLimitMB, 1e-9)
		}
		assert.Equal(t, []float64{10, 55, 90}, cpus)
	})

	t.Run("DBG-017 a worker run that reported nothing has an empty sample list, not an error", func(t *testing.T) {
		run := baseRun(job, newID())
		run.ExecutionMode = domain.ExecutionModeWorker
		require.NoError(t, q.CreateRun(ctx, run))

		bundle, err := readDebugBundle(ctx, q, scopedProject(run.ProjectID), run.ID)
		require.NoError(t, err)
		assert.Empty(t, bundle.ResourceSnapshots)
	})
}
