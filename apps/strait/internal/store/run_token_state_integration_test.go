//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestIntegration_GetRunTokenState_ReturnsStatusAttemptAndProject(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-run-token-state")
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID, OrgID: "org-1",
		Name: "Run Token State",
	}))

	job := &domain.Job{
		ProjectID:     projectID,
		Name:          "Token Job",
		Slug:          "token-job",
		ExecutionMode: domain.ExecutionModeWorker,
		TimeoutSecs:   60,
		MaxAttempts:   3,
	}
	require.NoError(t, q.CreateJob(ctx,
		job))

	run := &domain.JobRun{
		ID:        testutil.ID("run-token-state"),
		JobID:     job.ID,
		ProjectID: projectID,
		Status:    domain.RunStateRunning,
		Attempt:   2,
		Payload:   []byte(`{"ok":true}`),
	}
	require.NoError(t, q.CreateRun(ctx,
		run))

	got, err := q.GetRunTokenState(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, store.RunTokenState{
		State: domain.RunStateRunning, Attempt: 2, ClaimGeneration: 1, ProjectID: projectID, Kind: domain.RunKindJob,
	}, got)
}

func TestIntegration_GetRunTokenState_UsesSplitRunState(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-run-token-state-split")
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID, OrgID: "org-1",
		Name: "Run Token State Split",
	}))

	job := &domain.Job{
		ProjectID:     projectID,
		Name:          "Token Job Split",
		Slug:          "token-job-split",
		ExecutionMode: domain.ExecutionModeWorker,
		TimeoutSecs:   60,
		MaxAttempts:   3,
	}
	require.NoError(t, q.CreateJob(ctx,
		job))

	run := &domain.JobRun{
		ID:        testutil.ID("run-token-state-split"),
		JobID:     job.ID,
		ProjectID: projectID,
		Status:    domain.RunStateQueued,
		Attempt:   1,
		Payload:   []byte(`{"ok":true}`),
	}
	require.NoError(t, q.CreateRun(ctx,
		run))
	require.NoError(t, q.UpdateRunStatus(ctx, run.
		ID, domain.
		RunStateQueued, domain.RunStateRunning,
		map[string]any{
			"attempt": 2,
		}))

	got, err := q.GetRunTokenState(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, store.RunTokenState{
		State: domain.RunStateRunning, Attempt: 2, ClaimGeneration: 1, ProjectID: projectID, Kind: domain.RunKindJob,
	}, got)
	require.NoError(t, q.EnsureRunActiveForAttempt(ctx, scopedProject(projectID), run.
		ID, 2))
}
