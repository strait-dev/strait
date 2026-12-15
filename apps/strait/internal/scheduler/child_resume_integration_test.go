//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/testutil"
)

// SDK-092: the timer leader times out a child a run waits for, and the parent is
// queued again at once.
func TestTimerLeaderResumesTheParentOfAChildItTimesOut(t *testing.T) {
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
	_, err := pool.Exec(ctx,
		`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', $1, $2, now() - interval '1 second')`,
		child.ID, child.ProjectID)
	require.NoError(t, err)

	logger := slog.New(slog.DiscardHandler)
	callback := pipelines.NewStepCallback(st, pipelines.NewPipelineEngine(st, q, logger), logger)
	fired, err := pipelines.NewTimerDriver(st, callback, pool.Config().ConnString(), logger).FireDue(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, fired)

	ended, err := st.GetRun(ctx, child.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateTimedOut, ended.Status)
	got, err := st.GetRun(ctx, parent.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, got.Status)
}
