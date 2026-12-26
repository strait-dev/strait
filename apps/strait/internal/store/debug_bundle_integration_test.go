//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestReadDebugBundleSnapshot_DBG040 changes every part of a run while its bundle is being read.
func TestReadDebugBundleSnapshot_DBG040(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("proj-dbg-40"))
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))
	seedDebugCapture(t, ctx, run.ID, "before")
	project := scopedProject(run.ProjectID)

	require.NoError(t, q.ReadDebugBundle(ctx, project, run.ID, func(parts *store.DebugBundleParts) error {
		// These commit on other connections, after the head was read and before the parts are.
		seedDebugCapture(t, ctx, run.ID, "during")
		require.NoError(t, q.UpsertRunOutput(ctx, &domain.RunOutput{RunID: run.ID, OutputKey: "late", Value: []byte(`1`)}))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))

		attempts, err := collectPart(parts.Attempts)
		require.NoError(t, err)
		require.Len(t, attempts, 1)
		assert.Empty(t, attempts[0].Outcome, "the attempt still runs, as the run does")
		assert.Equal(t, domain.RunStateRunning, parts.Head.Run.Status)

		events, err := collectPart(parts.Events)
		require.NoError(t, err)
		checkpoints, err := collectPart(parts.Checkpoints)
		require.NoError(t, err)
		outputs, err := collectPart(parts.Outputs)
		require.NoError(t, err)
		samples, err := collectPart(parts.ResourceSnapshots)
		require.NoError(t, err)
		assert.Equal(t, []int{parts.Events.Stored, 1, 0, 1}, []int{len(events), len(checkpoints), len(outputs), len(samples)})
		for _, event := range events {
			assert.NotEqual(t, "during", event.Message)
		}
		return nil
	}))

	after, err := readDebugBundle(ctx, q, project, run.ID)
	require.NoError(t, err)
	assert.Len(t, after.Checkpoints, 2)
	assert.Len(t, after.Outputs, 1)
	assert.Equal(t, domain.RunStateCompleted, after.Run.Status)
}
