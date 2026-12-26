//go:build integration

package rest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
)

// startsBeforeQueue lets the listed run be released, start and wait again before the release
// queues it.
type startsBeforeQueue struct {
	*store.Queries
	startAndWait func(runID string)
}

func (s startsBeforeQueue) ListRunsWithSatisfiedDependencies(ctx context.Context, runs []domain.JobRun) ([]string, error) {
	satisfied, err := s.Queries.ListRunsWithSatisfiedDependencies(ctx, runs)
	for _, runID := range satisfied {
		s.startAndWait(runID)
	}
	return satisfied, err
}

// TestIntegration_DependencyRelease pins that a release queues only a run that has still never
// started when the move is written.
func TestIntegration_DependencyRelease(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	upstream := testutil.MustCreateJob(t, ctx, f.q, &testutil.JobOpts{ProjectID: &f.job.ProjectID})
	require.NoError(t, f.q.CreateJobDependency(ctx, &domain.JobDependency{JobID: f.job.ID, DependsOnJobID: upstream.ID}))

	t.Run("RUNS-239 a run that starts and waits after it was listed is not queued again", func(t *testing.T) {
		held, completed := domain.RunStateWaiting, domain.RunStateCompleted
		run := testutil.MustCreateRun(t, ctx, f.q, f.job, &testutil.RunOpts{Status: &held})
		done := testutil.MustCreateRun(t, ctx, f.q, upstream, &testutil.RunOpts{Status: &completed})
		var started []string
		releases := startsBeforeQueue{Queries: f.q, startAndWait: func(runID string) {
			started = append(started, runID)
			require.NoError(t, f.q.UpdateRunStatus(ctx, runID, domain.RunStateWaiting, domain.RunStateQueued, nil))
			f.restart(t, runID)
			require.NoError(t, f.q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateWaiting, nil))
		}}

		require.NoError(t, pipelines.NewStepCallback(releases, nil, nil).OnJobRunTerminal(ctx, done))

		require.Equal(t, []string{run.ID}, started)
		assert.Equal(t, domain.RunStateWaiting, f.read(t, run.ID).Parent)
	})
}
