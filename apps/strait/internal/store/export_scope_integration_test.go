//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBUN018_ExportStreamsNeverCrossProjects(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	jobA := mustCreateJob(t, ctx, q, testutil.ID("proj-export-a"))
	jobB := mustCreateJob(t, ctx, q, testutil.ID("proj-export-b"))
	runA := mustCreateRun(t, ctx, q, jobA)
	runB := mustCreateRun(t, ctx, q, jobB)

	t.Run("BUN-018 StreamJobs returns only the asked project", func(t *testing.T) {
		var ids []string
		require.NoError(t, q.StreamJobsScoped(ctx, scopedProject(testutil.ID("proj-export-a")), func(j *domain.Job) error {
			ids = append(ids, j.ID)
			assert.Equal(t, testutil.ID("proj-export-a"), j.ProjectID)
			return nil
		}))
		assert.Equal(t, []string{jobA.ID}, ids)
		assert.NotContains(t, ids, jobB.ID)
	})

	t.Run("BUN-018 StreamRuns returns only the asked project", func(t *testing.T) {
		var ids []string
		require.NoError(t, q.StreamRunsScoped(ctx, scopedProject(testutil.ID("proj-export-b")), time.Now().Add(-time.Hour), time.Now().Add(time.Hour), func(r *domain.JobRun) error {
			ids = append(ids, r.ID)
			assert.Equal(t, testutil.ID("proj-export-b"), r.ProjectID)
			return nil
		}))
		assert.Equal(t, []string{runB.ID}, ids)
		assert.NotContains(t, ids, runA.ID)
	})

	t.Run("BUN-018 a project with nothing streams nothing", func(t *testing.T) {
		count := 0
		require.NoError(t, q.StreamJobsScoped(ctx, scopedProject(testutil.ID("proj-export-none")), func(*domain.Job) error { count++; return nil }))
		require.NoError(t, q.StreamWorkflowsScoped(ctx, scopedProject(testutil.ID("proj-export-none")), func(*domain.Workflow) error { count++; return nil }))
		assert.Zero(t, count)
	})
}
