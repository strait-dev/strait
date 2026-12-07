//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deadLetters creates n dead_letter runs of job, finished one minute apart, oldest first.
func deadLetters(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, n int) []string {
	t.Helper()
	oldest := time.Now().UTC().Add(-time.Hour)
	ids := make([]string, n)
	for i := range ids {
		run := baseRun(job, newID())
		run.Status = domain.RunStateDeadLetter
		run.FailureReason = domain.FailureReasonJobError
		require.NoError(t, q.CreateRun(ctx, run))
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET finished_at = $1 WHERE id = $2`,
			oldest.Add(time.Duration(i)*time.Minute), run.ID)
		require.NoError(t, err)
		ids[i] = run.ID
	}
	return ids
}

func maskedRuns(t *testing.T, ctx context.Context) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `SELECT id::text FROM runs WHERE visible_until IS NOT NULL`)
	require.NoError(t, err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

func TestReaperSetReads(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-268 the jobs of a pass are read as GetJob reads each", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-jobs-by-ids")
		first := mustCreateJob(t, ctx, q, project)
		second := mustCreateJob(t, ctx, q, project)
		gone := newID()

		system := store.NewSystemScope("test")
		jobs, err := q.GetJobsByIDs(ctx, system, []string{first.ID, second.ID, first.ID, gone, ""})
		require.NoError(t, err)

		require.Len(t, jobs, 2)
		for _, id := range []string{first.ID, second.ID} {
			want, err := q.GetJob(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, want, jobs[id])
		}

		jobs, err = q.GetJobsByIDs(ctx, system, nil)
		require.NoError(t, err)
		assert.Empty(t, jobs)

		_, err = q.GetJobsByIDs(ctx, store.SystemScope{}, []string{first.ID})
		assert.ErrorIs(t, err, store.ErrMissingScope, "a read across projects names its background job")
	})

	t.Run("RUNS-142 depths of many jobs and projects match the single counts", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-depths")
		other := testutil.ID("project-depths-other")
		full := mustCreateJob(t, ctx, q, project)
		one := mustCreateJob(t, ctx, q, project)
		empty := mustCreateJob(t, ctx, q, other)
		ids := deadLetters(t, ctx, q, full, 3)
		deadLetters(t, ctx, q, one, 1)
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET visible_until = now() WHERE id = $1`, ids[0])
		require.NoError(t, err)
		scopes := []store.DLQScope{
			{ProjectID: project, JobID: full.ID},
			{ProjectID: project, JobID: full.ID},
			{ProjectID: project, JobID: one.ID},
			{ProjectID: other, JobID: empty.ID},
		}

		got, err := q.DLQDepths(ctx, scopes)
		require.NoError(t, err)

		testutil.AssertEqual(t, got, store.DLQCounts{
			Jobs: map[store.DLQScope]int{
				{ProjectID: project, JobID: full.ID}: 2,
				{ProjectID: project, JobID: one.ID}:  1,
				{ProjectID: other, JobID: empty.ID}:  0,
			},
			Projects: map[string]int{project: 3, other: 0},
		})
	})

	t.Run("RUNS-142 the overflow of many jobs is masked oldest first in one statement", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-mask")
		first := mustCreateJob(t, ctx, q, project)
		second := mustCreateJob(t, ctx, q, project)
		untouched := mustCreateJob(t, ctx, q, project)
		firstIDs := deadLetters(t, ctx, q, first, 3)
		secondIDs := deadLetters(t, ctx, q, second, 2)
		deadLetters(t, ctx, q, untouched, 1)

		masked, err := q.MaskDLQOverflow(ctx, map[store.DLQScope]int{
			{ProjectID: project, JobID: first.ID}:  2,
			{ProjectID: project, JobID: second.ID}: 5,
		})
		require.NoError(t, err)

		assert.EqualValues(t, 4, masked)
		assert.ElementsMatch(t, []string{firstIDs[0], firstIDs[1], secondIDs[0], secondIDs[1]}, maskedRuns(t, ctx))

		masked, err = q.MaskDLQOverflow(ctx, nil)
		require.NoError(t, err)
		assert.Zero(t, masked)
	})

	t.Run("RUNS-127 the children of many timed out runs are canceled together", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-descendants")
		job := mustCreateJob(t, ctx, q, project)
		child := func(parent string) string {
			run := baseRun(job, newID())
			run.Status = domain.RunStateQueued
			run.ParentRunID = parent
			require.NoError(t, q.CreateRun(ctx, run))
			return run.ID
		}
		first := executingRun(t, ctx, q, project)
		second := executingRun(t, ctx, q, project)
		children := []string{child(first.ID), child(second.ID)}
		children = append(children, child(children[0]))
		stranger := child("")

		canceled, err := q.CancelDescendantsOfRuns(ctx, []string{first.ID, second.ID}, time.Now(), "parent run timed out")
		require.NoError(t, err)

		assert.EqualValues(t, 3, canceled)
		for _, id := range children {
			assert.Equal(t, domain.RunStateCanceled, runState(t, ctx, q, id))
		}
		assert.Equal(t, domain.RunStateQueued, runState(t, ctx, q, stranger))

		canceled, err = q.CancelDescendantsOfRuns(ctx, nil, time.Now(), "parent run timed out")
		require.NoError(t, err)
		assert.Zero(t, canceled)
	})
}
