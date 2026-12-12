//go:build integration

package store_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestBUN067_DeploymentStateMovesInOrder(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("BUN-067 a draft cannot be promoted and stays a draft", func(t *testing.T) {
		dep := newDeployment(testutil.ID("proj-bun067-a"), "production", "node")
		require.NoError(t, q.CreateDeploymentVersion(ctx, dep))

		_, err := q.PromoteDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, dep.Environment, "op")
		require.ErrorIs(t, err, store.ErrDeploymentVersionNotFinalized)

		got, err := q.GetDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusDraft, got.Status)
		assert.Nil(t, got.PromotedAt)
	})

	t.Run("BUN-067 a failed promote leaves the currently promoted deployment promoted", func(t *testing.T) {
		live := newDeployment(testutil.ID("proj-bun067-b"), "production", "node")
		draft := newDeployment(testutil.ID("proj-bun067-b"), "production", "node")
		require.NoError(t, q.CreateDeploymentVersion(ctx, live))
		require.NoError(t, q.CreateDeploymentVersion(ctx, draft))
		_, err := q.FinalizeDeploymentVersionScoped(ctx, scopedProject(live.ProjectID), live.ID, "op")
		require.NoError(t, err)
		_, err = q.PromoteDeploymentVersionScoped(ctx, scopedProject(live.ProjectID), live.ID, live.Environment, "op")
		require.NoError(t, err)

		_, err = q.PromoteDeploymentVersionScoped(ctx, scopedProject(draft.ProjectID), draft.ID, draft.Environment, "op")
		require.ErrorIs(t, err, store.ErrDeploymentVersionNotFinalized)

		got, err := q.GetDeploymentVersionScoped(ctx, scopedProject(live.ProjectID), live.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusPromoted, got.Status)
		assert.NotNil(t, got.PromotedAt)
	})

	t.Run("BUN-067 draft then finalized then promoted, and finalize never demotes a promoted deployment", func(t *testing.T) {
		dep := newDeployment(testutil.ID("proj-bun067-c"), "production", "node")
		require.NoError(t, q.CreateDeploymentVersion(ctx, dep))

		fin, err := q.FinalizeDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, "op")
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusFinalized, fin.Status)
		require.NotNil(t, fin.FinalizedAt)

		prom, err := q.PromoteDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, dep.Environment, "op")
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusPromoted, prom.Status)
		require.NotNil(t, prom.PromotedAt)

		again, err := q.FinalizeDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, "op")
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusPromoted, again.Status, "finalizing a promoted deployment keeps it promoted")
		assert.NotNil(t, again.PromotedAt)
		assert.True(t, again.FinalizedAt.Equal(*fin.FinalizedAt), "the finalize time is kept")
	})

	t.Run("BUN-067 promote of a missing or foreign deployment is not found", func(t *testing.T) {
		dep := newDeployment(testutil.ID("proj-bun067-d"), "production", "node")
		require.NoError(t, q.CreateDeploymentVersion(ctx, dep))
		_, err := q.FinalizeDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, "op")
		require.NoError(t, err)

		_, err = q.PromoteDeploymentVersionScoped(ctx, scopedProject(testutil.ID("proj-other")), dep.ID, dep.Environment, "op")
		require.ErrorIs(t, err, store.ErrDeploymentVersionNotFound)
		_, err = q.PromoteDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), testutil.ID("missing"), dep.Environment, "op")
		require.ErrorIs(t, err, store.ErrDeploymentVersionNotFound)
	})

	t.Run("BUN-067 an old promoted deployment survives every retention sweep", func(t *testing.T) {
		dep := newDeployment(testutil.ID("proj-bun067-e"), "production", "node")
		require.NoError(t, q.CreateDeploymentVersion(ctx, dep))
		_, err := q.FinalizeDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, "op")
		require.NoError(t, err)
		_, err = q.PromoteDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID, dep.Environment, "op")
		require.NoError(t, err)

		old := time.Now().Add(-5 * 365 * 24 * time.Hour)
		_, err = testDB.Pool.Exec(ctx, `UPDATE deployment_versions SET created_at = $2, updated_at = $2, promoted_at = $2 WHERE id = $1`, dep.ID, old)
		require.NoError(t, err)

		// Run the retention sweeps that exist for runs and audit data.
		_, err = retainFor(ctx, q, dep.ProjectID, time.Hour)
		require.NoError(t, err)

		got, err := q.GetDeploymentVersionScoped(ctx, scopedProject(dep.ProjectID), dep.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusPromoted, got.Status)
	})
}

// TestBUN067_NoCodePathDeletesDeploymentVersions pins that deployment versions
// have no age based delete: the only removal is the purge of a deleted project,
// and the self reference is nulled, not cascaded.
func TestBUN067_NoCodePathDeletesDeploymentVersions(t *testing.T) {
	root := filepath.Join("..", "..", "internal")
	var offenders []string
	require.NoError(t, filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		text := strings.ToLower(string(raw))
		if strings.Contains(text, "delete from deployment_versions") {
			offenders = append(offenders, path)
		}
		return nil
	}))
	assert.Empty(t, offenders, "deployment versions are kept; no sweep may delete them by age")
}
