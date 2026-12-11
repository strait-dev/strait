//go:build integration

package scheduler_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"
)

// Not parallel: it reads the process default logger.
func TestIntegration_Reaper_MonitorsDeadLetterDepthOfRealStore(t *testing.T) {
	t.Run("RUNS-307 warns for a job past its threshold", func(t *testing.T) {
		ctx := context.Background()
		st := intTestStore(t)
		intTestClean(t, ctx)

		threshold := 2
		job := intCreateJob(t, ctx, st, testutil.ID("proj-runs-307"), func(j *domain.Job) {
			j.DLQAlertThreshold = &threshold
		})
		for range threshold {
			run := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateRunning}
			require.NoError(t, st.CreateRun(ctx, run))
			require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateDeadLetter,
				map[string]any{"failure_reason": domain.FailureReasonJobError}))
		}

		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		t.Cleanup(func() { slog.SetDefault(previous) })

		scheduler.NewReaper(st, time.Minute, 5*time.Minute, 0, 0, false, nil).ReapOnce(ctx)

		assert.Contains(t, logs.String(), `msg="DLQ threshold exceeded" job_id=`+job.ID+" dlq_count=2 threshold=2")
	})
}
