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

// heldRunFixture makes a job that depends on another and one that does not.
type heldRunFixture struct {
	dependency *domain.Job
	dependent  *domain.Job
	free       *domain.Job
}

func newHeldRunFixture(t *testing.T, ctx context.Context, q *store.Queries, name string) heldRunFixture {
	t.Helper()
	projectID := testutil.ID(name)
	f := heldRunFixture{
		dependency: mustCreateJob(t, ctx, q, projectID),
		dependent:  mustCreateJob(t, ctx, q, projectID),
		free:       mustCreateJob(t, ctx, q, projectID),
	}
	require.NoError(t, q.CreateJobDependency(ctx, &domain.JobDependency{
		JobID:          f.dependent.ID,
		DependsOnJobID: f.dependency.ID,
	}))
	return f
}

func waitingRun(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, mutate func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateWaiting
	if mutate != nil {
		mutate(run)
	}
	require.NoError(t, q.CreateRun(ctx, run))
	return run
}

// DEPREL-001: the pager lists the runs held on job dependencies and no other waiting run.
func TestListHeldRuns_OnlyRunsHeldOnDependencies(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	f := newHeldRunFixture(t, ctx, q, "project-held-runs-kinds")

	held := waitingRun(t, ctx, q, f.dependent, nil)

	started := time.Now().Add(-time.Minute)
	waitingRun(t, ctx, q, f.dependent, func(r *domain.JobRun) { r.StartedAt = &started })
	retry := time.Now().Add(time.Hour)
	waitingRun(t, ctx, q, f.dependent, func(r *domain.JobRun) { r.NextRetryAt = &retry })
	waitingRun(t, ctx, q, f.free, nil)
	queued := baseRun(f.dependent, newID())
	require.NoError(t, q.CreateRun(ctx, queued))

	runs, err := q.ListHeldRuns(ctx, scopedSystem(), nil, 100)
	require.NoError(t, err)
	require.Len(t, runs, 1, "an event wait, a snooze, a job without dependencies and a queued run are not held")
	assert.Equal(t, held.ID, runs[0].ID)
}

// DEPREL-002: pages resume after the cursor, so a backlog larger than one page, or than the
// 1000 runs the callback lists, is read to its end.
func TestListHeldRuns_PagesPastTheCursor(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	f := newHeldRunFixture(t, ctx, q, "project-held-runs-pages")

	const total = 25
	want := make([]string, 0, total)
	for range total {
		want = append(want, waitingRun(t, ctx, q, f.dependent, nil).ID)
	}

	var (
		got    []string
		after  *store.HeldRunCursor
		pages  int
		lastAt time.Time
	)
	for {
		page, err := q.ListHeldRuns(ctx, scopedSystem(), after, 10)
		require.NoError(t, err)
		for _, run := range page {
			assert.False(t, run.CreatedAt.Before(lastAt), "runs come oldest first")
			lastAt = run.CreatedAt
			got = append(got, run.ID)
		}
		pages++
		if len(page) < 10 {
			break
		}
		last := page[len(page)-1]
		after = &store.HeldRunCursor{CreatedAt: last.CreatedAt, ID: last.ID}
		require.LessOrEqual(t, pages, 5, "the cursor must advance")
	}
	assert.Equal(t, 3, pages)
	assert.ElementsMatch(t, want, got, "every held run is listed once")
}

// DEPREL-003: a run created while the pager is mid-way is listed by a later page or a later pass,
// and the cursor never lists a run twice.
func TestListHeldRuns_CursorIsExclusive(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	f := newHeldRunFixture(t, ctx, q, "project-held-runs-cursor")

	first := waitingRun(t, ctx, q, f.dependent, nil)
	second := waitingRun(t, ctx, q, f.dependent, nil)

	page, err := q.ListHeldRuns(ctx, scopedSystem(), nil, 1)
	require.NoError(t, err)
	require.Len(t, page, 1)
	assert.Equal(t, first.ID, page[0].ID)

	page, err = q.ListHeldRuns(ctx, scopedSystem(), &store.HeldRunCursor{CreatedAt: page[0].CreatedAt, ID: page[0].ID}, 1)
	require.NoError(t, err)
	require.Len(t, page, 1)
	assert.Equal(t, second.ID, page[0].ID)

	page, err = q.ListHeldRuns(ctx, scopedSystem(), &store.HeldRunCursor{CreatedAt: page[0].CreatedAt, ID: page[0].ID}, 1)
	require.NoError(t, err)
	assert.Empty(t, page)
}

// DEPREL-004: a pager without a job named is refused, like every system read.
func TestListHeldRuns_RequiresASystemScope(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	_, err := q.ListHeldRuns(ctx, store.SystemScope{}, nil, 10)
	require.ErrorIs(t, err, store.ErrMissingScope)
}
