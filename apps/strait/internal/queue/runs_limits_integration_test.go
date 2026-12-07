//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// limitedRunSet stores runs of one job and sets the job's limits on their state
// rows, the way the trigger path stamps them.
type limitedRunSet struct {
	ctx context.Context
	q   *queue.PgQueQueue
	st  *store.Queries
	job *domain.Job
}

func newLimitedRunSet(t *testing.T, projectID string) *limitedRunSet {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	mustClean(t, ctx)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "limits-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 100,
	})
	set := &limitedRunSet{ctx: ctx, q: q, st: mustStore(t)}
	set.job = mustCreateJob(t, ctx, set.st, projectID)
	return set
}

func (s *limitedRunSet) enqueue(t *testing.T, key string) string {
	t.Helper()
	run := &domain.JobRun{ID: newID(), JobID: s.job.ID, ProjectID: s.job.ProjectID, ConcurrencyKey: key}
	require.NoError(t, s.q.Enqueue(s.ctx, run))
	return run.ID
}

func (s *limitedRunSet) setLimits(t *testing.T, maxConcurrency, maxPerKey int) {
	t.Helper()
	_, err := testDB.Pool.Exec(s.ctx,
		`UPDATE job_run_state SET job_max_concurrency = $2, job_max_concurrency_per_key = $3 WHERE job_id = $1`,
		s.job.ID, maxConcurrency, maxPerKey)
	require.NoError(t, err)
}

func (s *limitedRunSet) claim(t *testing.T, n int) []domain.JobRun {
	t.Helper()
	require.NoError(t, s.q.ForceTick(s.ctx, "http"))
	runs, err := s.q.DequeueN(s.ctx, n)
	require.NoError(t, err)
	return runs
}

// reclaim re-sends the ready events of runs that were refused at the limit, as
// the ready-run reconciler does once their marker is stale, and then claims.
func (s *limitedRunSet) reclaim(t *testing.T, n int) []domain.JobRun {
	t.Helper()
	_, err := testDB.Pool.Exec(s.ctx, `UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - interval '1 minute'`)
	require.NoError(t, err)
	_, err = s.q.ReconcileReadyRuns(s.ctx, 100)
	require.NoError(t, err)
	return s.claim(t, n)
}

func (s *limitedRunSet) active(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(s.ctx, `
		SELECT count(*)
		FROM job_run_active_claims c
		JOIN job_run_state st ON st.run_id = c.run_id AND st.ready_generation = c.ready_generation
		LEFT JOIN job_run_terminal_state t ON t.run_id = c.run_id
		WHERE st.job_id = $1 AND t.run_id IS NULL`, s.job.ID).Scan(&n))
	return n
}

func (s *limitedRunSet) finish(t *testing.T, runID string) {
	t.Helper()
	require.NoError(t, s.st.UpdateRunStatus(s.ctx, runID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now()}))
}

func claimedKeys(runs []domain.JobRun) []string {
	keys := make([]string, 0, len(runs))
	for _, run := range runs {
		keys = append(keys, run.ConcurrencyKey)
	}
	return keys
}

func TestRunsConcurrencyLimitsAtClaim(t *testing.T) {
	t.Run("RUNS-186 two runs with the same key never run together and a different key runs beside them", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-186"))
		a1 := set.enqueue(t, "a")
		a2 := set.enqueue(t, "a")
		set.enqueue(t, "b")
		set.setLimits(t, 0, 1)

		first := set.claim(t, 3)
		require.Len(t, first, 2, "one run per key is admitted")
		assert.ElementsMatch(t, []string{"a", "b"}, claimedKeys(first))

		assert.Empty(t, set.claim(t, 3), "the second run with key a waits while the first runs")

		var claimedA string
		for _, run := range first {
			if run.ConcurrencyKey == "a" {
				claimedA = run.ID
			}
		}
		require.Contains(t, []string{a1, a2}, claimedA)
		set.finish(t, claimedA)

		next := set.reclaim(t, 3)
		require.Len(t, next, 1, "the waiting run starts once the key is free")
		assert.Equal(t, "a", next[0].ConcurrencyKey)
		assert.NotEqual(t, claimedA, next[0].ID)
	})

	t.Run("RUNS-187 a limit of 3 admits the third run, refuses the fourth, and lowering it later leaves running runs alone", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-187"))
		for range 5 {
			set.enqueue(t, "")
		}
		set.setLimits(t, 3, 0)

		first := set.claim(t, 2)
		require.Len(t, first, 2, "N-1 running admits one more run")

		second := set.claim(t, 2)
		require.Len(t, second, 1, "the third run reaches the limit and the fourth is refused")

		assert.Empty(t, set.claim(t, 2), "N running admits nothing")

		set.setLimits(t, 1, 0)
		assert.Equal(t, 3, set.active(t), "a lower limit does not stop the runs already running")
		assert.Empty(t, set.claim(t, 2), "a lower limit blocks new claims until the running count drops")

		for _, run := range append(first, second...) {
			set.finish(t, run.ID)
		}
		assert.Len(t, set.reclaim(t, 2), 1, "with nothing running the lowered limit admits one run")
	})

	t.Run("RUNS-194 the claim limit comes from Postgres alone, so a stopped limiter store changes nothing", func(t *testing.T) {
		// The queue holds no Redis client: this suite runs with only Postgres
		// reachable, and the limit still holds.
		set := newLimitedRunSet(t, testutil.ID("project-runs-194"))
		for range 3 {
			set.enqueue(t, "")
		}
		set.setLimits(t, 1, 0)

		assert.Len(t, set.claim(t, 3), 1, "nothing starts above the limit")
		assert.Empty(t, set.claim(t, 3))

		assert.Equal(t, 1, set.active(t), "the other runs stay queued, unclaimed")
	})
}
