//go:build integration

package worker_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The other poison pill tests run on a mock store and no pool, so none of them writes the end of
// the run through the completion batch, as every server does.
func TestRUNS119_PoisonPillEndsTheRunInTheDatabase(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	broken := &domain.EndpointError{StatusCode: 500, Body: "broken"}

	for name, threshold := range map[string]int{"the first error ends it": 1, "a retry counts towards it": 2} {
		t.Run(name, func(t *testing.T) {
			mustCleanEnv(t, ctx)
			st := store.New(env.DB.Pool)
			job := mustCreateJob(t, ctx, st, testutil.ID("project-poison"), "http://localhost")
			job.PoisonPillThreshold, job.MaxAttempts = &threshold, 10
			run, err := st.GetRun(ctx, dequeuedRun(t, env, job).ID)
			require.NoError(t, err)
			exec := newDispatchNode(t, env, loopbackHTTPClient())
			for range threshold - 1 {
				require.True(t, exec.FailForTest(ctx, run, job, broken))
				require.Equal(t, domain.RunStateQueued, runStatus(t, st, run.ID))
				require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
				// The next attempt reads the count from the row.
				run, err = st.GetRun(ctx, run.ID)
				require.NoError(t, err)
			}

			written := exec.FailForTest(ctx, run, job, broken)

			assert.True(t, written, "the end of the run was written")
			got, err := st.GetRun(ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateDeadLetter, got.Status)
			assert.Equal(t, threshold, got.Attempt)
			assert.Contains(t, got.Error, "poison pill detected")
		})
	}
}
