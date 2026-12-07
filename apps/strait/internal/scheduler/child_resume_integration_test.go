//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SDK-092: the reaper times out a child a run waits for, and the parent is
// queued again at once.
func TestReaperResumesTheParentOfAChildItTimesOut(t *testing.T) {
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	q := intTestQueue(t)
	pool := getTestDB(t).Pool
	job := intCreateJob(t, ctx, st, testutil.ID("proj-child-resume"))

	running := domain.RunStateRunning
	parent := testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: &running})
	require.NoError(t, st.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
	child := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID, ParentRunID: parent.ID}
	require.NoError(t, q.Enqueue(ctx, child))
	testutil.MustAwaitChild(t, ctx, st, parent, child.ID)
	_, err := pool.Exec(ctx, `UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1`, child.ID)
	require.NoError(t, err)

	scheduler.NewReaper(st, time.Hour, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil).ReapOnce(ctx)

	ended, err := st.GetRun(ctx, child.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateTimedOut, ended.Status)
	got, err := st.GetRun(ctx, parent.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, got.Status)
}
