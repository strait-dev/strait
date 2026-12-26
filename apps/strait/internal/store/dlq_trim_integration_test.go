//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func runningRunsOf(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range ids {
		run := baseRun(job, newID())
		run.Status = domain.RunStateRunning
		require.NoError(t, q.CreateRun(ctx, run))
		ids[i] = run.ID
	}
	return ids
}

func deadLetterMoves(limits store.DLQLimits, ids ...string) []store.RunMove {
	return lo.Map(ids, func(id string, _ int) store.RunMove {
		return store.RunMove{
			RunID: id, From: domain.RunStateRunning, To: domain.RunStateDeadLetter,
			Fields:           store.RunFields{FinishedAt: store.WriteTime(time.Now()), Error: store.WriteValue("gave up"), FailureReason: domain.FailureReasonCrash},
			DeadLetterLimits: limits,
		}
	})
}

func visibleLetters(t *testing.T, ctx context.Context, job *domain.Job) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'dead_letter' AND visible_until IS NULL`,
		job.ID).Scan(&n))
	return n
}

func moveEach(t *testing.T, ctx context.Context, q *store.Queries, moves []store.RunMove) {
	t.Helper()
	results, err := q.MoveRuns(ctx, moves)
	require.NoError(t, err)
	require.NoError(t, errors.Join(results...))
}

// oneAtATime is the drop_oldest rule applied to one run after the other.
func oneAtATime(depth, entrants int, limits store.DLQLimits) int {
	for range entrants {
		full := (limits.MaxPerJob > 0 && depth >= limits.MaxPerJob) ||
			(limits.MaxPerProject > 0 && depth >= limits.MaxPerProject)
		if full && depth > 0 {
			depth--
		}
		depth++
	}
	return depth
}

func TestMoveRunsTrimsDeadLetters(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-142 a batch into a full queue hides the oldest in one round trip", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim"))
		old := deadLetters(t, ctx, q, job, 3)
		entrants := runningRunsOf(t, ctx, q, job, 2)
		counter := &testutil.RoundTrips{}
		pool, err := testDB.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)

		moveEach(t, ctx, store.New(pool), deadLetterMoves(store.DLQLimits{MaxPerJob: 3}, entrants...))

		assert.EqualValues(t, 1, counter.Count())
		assert.ElementsMatch(t, old[:2], maskedRuns(t, ctx))
		assert.Equal(t, 3, visibleLetters(t, ctx, job))
	})

	t.Run("RUNS-142 a full project takes the room from the jobs that entered", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-trim-wide")
		entering := mustCreateJob(t, ctx, q, project)
		other := mustCreateJob(t, ctx, q, project)
		old := deadLetters(t, ctx, q, entering, 2)
		deadLetters(t, ctx, q, other, 1)

		moveEach(t, ctx, q, deadLetterMoves(store.DLQLimits{MaxPerProject: 3}, runningRunsOf(t, ctx, q, entering, 1)...))

		assert.Equal(t, old[:1], maskedRuns(t, ctx))
		assert.Equal(t, 2, visibleLetters(t, ctx, entering))
		assert.Equal(t, 1, visibleLetters(t, ctx, other))
	})

	t.Run("RUNS-142 a job's first dead letter has none of its own to hide", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-trim-first")
		full := mustCreateJob(t, ctx, q, project)
		fresh := mustCreateJob(t, ctx, q, project)
		deadLetters(t, ctx, q, full, 2)

		moveEach(t, ctx, q, deadLetterMoves(store.DLQLimits{MaxPerProject: 2}, runningRunsOf(t, ctx, q, fresh, 1)...))

		assert.Empty(t, maskedRuns(t, ctx))
		assert.Equal(t, 1, visibleLetters(t, ctx, fresh))
	})

	t.Run("RUNS-142 a refused move hides nothing", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-refused"))
		deadLetters(t, ctx, q, job, 2)
		moves := deadLetterMoves(store.DLQLimits{MaxPerJob: 2}, runningRunsOf(t, ctx, q, job, 1)...)
		moves[0].Claim = 99

		results, err := q.MoveRuns(ctx, moves)
		require.NoError(t, err)

		require.ErrorIs(t, results[0], store.ErrRunConflict)
		assert.Empty(t, maskedRuns(t, ctx))
	})

	t.Run("RUNS-142 the move and the trim are seen together", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-atomic"))
		old := deadLetters(t, ctx, q, job, 2)
		entrant := runningRunsOf(t, ctx, q, job, 1)
		holder := holdRow(t, ctx, runRow, old[0])

		blockedWrite(t, ctx, holder, moveAll(ctx, q, deadLetterMoves(store.DLQLimits{MaxPerJob: 2}, entrant...)...), func() {
			assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, entrant[0]), "the move has not committed without its trim")
		})

		assert.Equal(t, domain.RunStateDeadLetter, runState(t, ctx, q, entrant[0]))
		assert.Equal(t, old[:1], maskedRuns(t, ctx))
	})

	t.Run("RUNS-142 a batch counts only once the one before it has committed", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-race"))
		old := deadLetters(t, ctx, q, job, 1)
		entrants := runningRunsOf(t, ctx, q, job, 2)
		limits := store.DLQLimits{MaxPerJob: 2}
		// The first batch has moved and trimmed but not committed. Neither it nor a second one
		// counts the other, so each alone would find room.
		first, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = first.Rollback(context.Background()) })
		moveEach(t, ctx, store.New(first), deadLetterMoves(limits, entrants[0]))

		blockedWrite(t, ctx, first, moveAll(ctx, q, deadLetterMoves(limits, entrants[1])...), func() {})

		assert.Equal(t, 2, visibleLetters(t, ctx, job))
		assert.Equal(t, old, maskedRuns(t, ctx))
	})

	t.Run("RUNS-142 a context-routed store trims too", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-routed"))
		old := deadLetters(t, ctx, q, job, 1)

		moveEach(t, ctx, store.NewWithContextRouting(testDB.Pool),
			deadLetterMoves(store.DLQLimits{MaxPerJob: 1}, runningRunsOf(t, ctx, q, job, 1)...))

		assert.Equal(t, old, maskedRuns(t, ctx))
	})

	t.Run("RUNS-142 one job's trim equals the rule applied one run at a time", func(t *testing.T) {
		mustClean(t, ctx)
		for existing := range 4 {
			for entrants := 1; entrants <= 3; entrants++ {
				for _, limits := range []store.DLQLimits{
					{MaxPerJob: 1}, {MaxPerJob: 2}, {MaxPerProject: 1}, {MaxPerProject: 3}, {MaxPerJob: 3, MaxPerProject: 2},
				} {
					job := mustCreateJob(t, ctx, q, newID())
					deadLetters(t, ctx, q, job, existing)

					moveEach(t, ctx, q, deadLetterMoves(limits, runningRunsOf(t, ctx, q, job, entrants)...))

					assert.Equal(t, oneAtATime(existing, entrants, limits), visibleLetters(t, ctx, job),
						"existing=%d entrants=%d limits=%+v", existing, entrants, limits)
				}
			}
		}
	})
}

func TestUpdateRunStatusForActiveRunTrimmed(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	reasons := func() map[string]any {
		return map[string]any{"finished_at": time.Now(), "error": "gave up", "failure_reason": domain.FailureReasonCrash}
	}

	t.Run("RUNS-142 a fenced move into a full queue hides the oldest in its own transaction", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-fenced"))
		old := deadLetters(t, ctx, q, job, 3)
		entrant := runningRunsOf(t, ctx, q, job, 1)[0]

		require.NoError(t, q.UpdateRunStatusForActiveRunTrimmed(ctx, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, reasons(), 1, store.DLQLimits{MaxPerJob: 3}))

		assert.Equal(t, old[:1], maskedRuns(t, ctx))
		assert.Equal(t, 3, visibleLetters(t, ctx, job))
	})

	t.Run("RUNS-142 a move from another attempt hides nothing and leaves the run alone", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-stale-attempt"))
		deadLetters(t, ctx, q, job, 2)
		entrant := runningRunsOf(t, ctx, q, job, 1)[0]

		err := q.UpdateRunStatusForActiveRunTrimmed(ctx, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, reasons(), 7, store.DLQLimits{MaxPerJob: 2})

		require.ErrorIs(t, err, store.ErrRunConflict)
		assert.Empty(t, maskedRuns(t, ctx))
		run, getErr := q.GetRun(ctx, entrant)
		require.NoError(t, getErr)
		assert.Equal(t, domain.RunStateRunning, run.Status)
	})

	t.Run("RUNS-142 a repeat of the move succeeds and ends with the queue within its limit", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-repeat"))
		deadLetters(t, ctx, q, job, 2)
		entrant := runningRunsOf(t, ctx, q, job, 1)[0]
		limits := store.DLQLimits{MaxPerJob: 2}

		require.NoError(t, q.UpdateRunStatusForActiveRunTrimmed(ctx, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, reasons(), 1, limits))
		require.NoError(t, q.UpdateRunStatusForActiveRunTrimmed(ctx, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, reasons(), 1, limits))

		assert.Equal(t, 2, visibleLetters(t, ctx, job))
	})

	t.Run("RUNS-142 a move that is not into dead_letter takes the plain path", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-trim-plain"))
		deadLetters(t, ctx, q, job, 2)
		entrant := runningRunsOf(t, ctx, q, job, 1)[0]

		require.NoError(t, q.UpdateRunStatusForActiveRunTrimmed(ctx, entrant,
			domain.RunStateRunning, domain.RunStateFailed, reasons(), 1, store.DLQLimits{MaxPerJob: 2}))

		assert.Empty(t, maskedRuns(t, ctx))
	})
}
