//go:build integration

package store_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func TestUpdatePipelineStepApproval_PIPE114(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-update-approval"), domain.StepPending)

	approval := &domain.PipelineStepApproval{
		ID:                newID(),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         []string{"user-a", "user-b"},
		Status:            "pending",
		RequestedAt:       time.Now().UTC().Add(-10 * time.Minute),
	}
	require.NoError(t, q.CreatePipelineStepApproval(ctx, approval))

	now := time.Now().UTC()
	require.NoError(t, q.UpdatePipelineStepApproval(ctx, approval.
		ID, "approved",
		"user-a",

		&now, ""))

	got, err := q.GetPipelineStepApprovalByStepRunID(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, "approved",

		got.
			Status)
	require.Equal(t, "user-a",

		got.ApprovedBy,
	)

	// Not found.
	err = q.UpdatePipelineStepApproval(ctx, newID(), "approved", "user-a", &now, "")
	require.Error(t, err)
}

func TestUpdatePipelineStepApproval_RejectsStaleDecision_APPR026_PIPE118(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-update-approval-stale"), domain.StepPending)

	approval := &domain.PipelineStepApproval{
		ID:                newID(),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         []string{"user-a", "user-b"},
		Status:            domain.ApprovalStatusPending,
		RequestedAt:       time.Now().UTC().Add(-10 * time.Minute),
	}
	require.NoError(t, q.CreatePipelineStepApproval(ctx, approval))

	now := time.Now().UTC()
	require.NoError(t, q.UpdatePipelineStepApproval(ctx, approval.
		ID, domain.
		ApprovalStatusApproved,

		"user-a", &now, "",
	))

	err := q.UpdatePipelineStepApproval(ctx, approval.ID, domain.ApprovalStatusRejected, "user-b", &now, "late rejection")
	require.ErrorIs(t, err, store.
		ErrRunConflict)

	got, err := q.GetPipelineStepApprovalByStepRunID(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		ApprovalStatusApproved,

		got.Status,
	)
	require.Equal(t, "user-a",

		got.ApprovedBy,
	)
}

func TestUpdatePipelineStepApproval_ConcurrentApprovalHasSingleWinner_APPR027(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-update-approval-race"), domain.StepPending)

	approval := &domain.PipelineStepApproval{
		ID:                newID(),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         []string{"user-a", "user-b"},
		Status:            domain.ApprovalStatusPending,
		RequestedAt:       time.Now().UTC().Add(-10 * time.Minute),
	}
	require.NoError(t, q.CreatePipelineStepApproval(ctx, approval))

	const contenders = 24
	var successes int64
	var conflicts int64
	wg := tasks.New(t)
	for i := range contenders {
		wg.Go(func() {
			now := time.Now().UTC()
			err := q.UpdatePipelineStepApproval(ctx, approval.ID, domain.ApprovalStatusApproved, "user-"+newID(), &now, "")
			switch {
			case err == nil:
				atomic.AddInt64(&successes, 1)
			case errors.Is(err, store.ErrRunConflict):
				atomic.AddInt64(&conflicts, 1)
			default:
				assert.Failf(t, "test failure", "contender %d UpdatePipelineStepApproval() error = %v", i, err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, successes)
	require.EqualValues(t, contenders-
		1,
		conflicts)

	got, err := q.GetPipelineStepApprovalByStepRunID(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		ApprovalStatusApproved,

		got.Status,
	)
}

func TestListApprovalsPastReminderPoint_PIPE122(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-approvals-reminder"), domain.StepPending)

	// Create an approval that is past the 50% reminder point.
	requestedAt := time.Now().UTC().Add(-30 * time.Minute)
	expiresAt := time.Now().UTC().Add(10 * time.Minute) // 40min total, 30 elapsed = 75% past.
	approval := &domain.PipelineStepApproval{
		ID:                newID(),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         []string{"user-a"},
		Status:            "pending",
		RequestedAt:       requestedAt,
		ExpiresAt:         &expiresAt,
	}
	require.NoError(t, q.CreatePipelineStepApproval(ctx, approval))

	approvals, err := q.ListApprovalsPastReminderPoint(ctx)
	require.NoError(t, err)
	require.Len(t, approvals,

		1)
	require.Equal(t, approval.
		ID, approvals[0].ID,
	)
}

func TestGetApprovalStats_PIPE124(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-approval-stats")
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new("approval-stats-step"),
	})
	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
	})
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, wfRun.ID, step.ID, &testutil.PipelineStepRunOpts{
		Status:  testutil.Ptr(domain.StepPending),
		StepRef: new(step.StepRef),
	})

	now := time.Now().UTC()
	approval := &domain.PipelineStepApproval{
		ID:                newID(),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         []string{"user-a"},
		Status:            "pending",
		RequestedAt:       now.Add(-5 * time.Minute),
	}
	require.NoError(t, q.CreatePipelineStepApproval(ctx, approval))

	from := now.Add(-1 * time.Hour)
	to := now.Add(1 * time.Hour)
	stats, err := q.GetApprovalStatsScoped(ctx, scopedProject(projectID), from, to)
	require.NoError(t, err)
	require.Equal(t, 1, stats.
		TotalRequested,
	)
	require.Equal(t, 1, stats.
		TotalPending,
	)

	// Empty range.
	emptyStats, err := q.GetApprovalStatsScoped(ctx, scopedProject(projectID), now.Add(-2*time.Hour), now.Add(-1*time.Hour))
	require.NoError(t, err)
	require.Equal(t, 0, emptyStats.
		TotalRequested,
	)
}

func TestGetStepRunByPipelineRunAndRef_LookupAndNotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-run-by-ref"), domain.StepPending)

	got, err := q.GetStepRunByPipelineRunAndRef(ctx, wfRun.ID, stepRun.StepRef)
	require.NoError(t, err)
	require.Equal(t, stepRun.
		ID, got.
		ID)

	// Not found.
	_, err = q.GetStepRunByPipelineRunAndRef(ctx, wfRun.ID, "nonexistent-ref")
	require.ErrorIs(t, err, store.ErrPipelineStepRunNotFound)
}

func TestGetPipelineStepApprovalByStepRunID_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	got, err := q.GetPipelineStepApprovalByStepRunID(ctx, newID())
	require.NoError(t, err)
	require.Nil(t, got)
}

// mustCreatePipelineStepFixtureApproval helper is intentionally not added;
// we reuse mustCreatePipelineStepFixture from the main integration test file.
