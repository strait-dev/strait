//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestPipelineStepLock(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)

	t.Run("PIPE-261 a lock that waited for the run returns the step as the holder left it", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-lock-wait"), domain.StepRunning)

		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(ctx) })
		_, err = holder.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE`, wfRun.ID)
		require.NoError(t, err)

		type locked struct {
			run  *domain.PipelineRun
			step *domain.PipelineStepRun
			err  error
		}
		done := make(chan locked, 1)
		go func() {
			var got locked
			got.err = q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
				got.run, got.step, got.err = tx.LockPipelineStep(ctx, stepRun.ID)
				return got.err
			})
			done <- got
		}()

		select {
		case <-done:
			t.Fatal("the lock returned while the run was held")
		case <-time.After(300 * time.Millisecond):
		}
		_, err = holder.Exec(ctx, `UPDATE pipeline_step_runs SET status = 'completed', finished_at = now() WHERE id = $1`, stepRun.ID)
		require.NoError(t, err)
		_, err = holder.Exec(ctx, `UPDATE runs SET state = 'paused' WHERE id = $1`, wfRun.ID)
		require.NoError(t, err)
		require.NoError(t, holder.Commit(ctx))

		got := <-done
		require.NoError(t, got.err)
		require.NotNil(t, got.step)
		assert.Equal(t, domain.StepCompleted, got.step.Status, "the step is read as of the lock")
		assert.Equal(t, domain.PipelineRunStatus("paused"), got.run.Status, "the run is read as of the lock")
	})

	t.Run("PIPE-261 locking the steps of job runs returns each run once with its steps", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-lock-many"), domain.StepRunning)
		assert.NotEmpty(t, wfRun.ID)
		assert.NotEmpty(t, stepRun.ID)

		runs, steps, err := q.LockPipelineStepsByJobRunIDs(ctx, []string{testutil.ID("no-such-job-run")})
		require.NoError(t, err)
		assert.Empty(t, runs)
		assert.Empty(t, steps)
	})
}
