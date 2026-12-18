//go:build integration

package queue_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// parkBacklog writes n parked runs of key, as the enqueue path and a claim at the limit leave them. They are
// older than every run of the set, the first one the oldest. like is a run of the job they copy.
func (s *limitedRunSet) parkBacklog(t *testing.T, like, key string, n int) {
	t.Helper()
	// A run of the backlog that is released goes to a queue nobody reads.
	_, err := testDB.Pool.Exec(s.ctx, `SELECT pgque.create_queue('backlog')`)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(s.ctx, `
		WITH backlog AS (
			INSERT INTO runs (id, project_id, definition_id, version_id, concurrency_key, state, queued_at, created_at)
			SELECT uuidv7(), r.project_id, r.definition_id, r.version_id, $2, 'queued', now(),
			       now() - interval '1 hour' + make_interval(secs => i)
			FROM runs r, generate_series(1, $3::int) i WHERE r.id = $1
			RETURNING id, project_id, definition_id, concurrency_key, ready_generation, priority, created_at
		)
		INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation,
		                        priority, run_created_at, queue_name, payload)
		SELECT id, project_id, definition_id, concurrency_key, ready_generation, priority, created_at, 'backlog', '{}'
		FROM backlog`, like, key, n)
	require.NoError(t, err)
}

// releasedKeys are the keys of the runs sent again and not claimed yet, in the order of the job.
func (s *limitedRunSet) releasedKeys(t *testing.T) []string {
	t.Helper()
	var keys []string
	require.NoError(t, testDB.Pool.QueryRow(s.ctx, `
		SELECT COALESCE(array_agg(p.concurrency_key ORDER BY p.priority DESC, p.run_created_at, p.run_id), '{}')
		FROM run_parked p JOIN runs r ON r.id = p.run_id AND r.state = 'queued'
		WHERE p.released_at IS NOT NULL`).Scan(&keys))
	return keys
}

// The first 1000 parked runs of the job are those of full keys.
func TestRunsFreeKeyBehindABacklogOfAFullKey(t *testing.T) {
	t.Run("RUNS-186 a run of a free key starts while 1000 older runs of a full key wait", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-186-backlog"))
		set.setLimits(t, 2, 1)
		set.enqueue(t, "x")
		z := set.enqueue(t, "z")
		require.Len(t, set.claim(t, 2), 2, "x and z take both job places")
		set.parkBacklog(t, z, "x", 1000)
		free := set.enqueue(t, "y")
		require.Empty(t, set.claim(t, 1), "the job is full, so the run parks")

		set.finish(t, z)
		_, err := set.q.ReleaseParkedRuns(set.ctx, 100)
		require.NoError(t, err)

		next := set.claim(t, 1)
		require.Len(t, next, 1, "one of the two job places is free and so is key y")
		assert.Equal(t, free, next[0].ID)
	})

	t.Run("RUNS-487 the end of a run starts the next free key behind backlogs of several full keys", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-487"))
		set.setLimits(t, 4, 1)
		full := []string{"a", "b", "c"}
		first := set.enqueue(t, full[0])
		for _, key := range full[1:] {
			set.enqueue(t, key)
		}
		last := set.enqueue(t, "z")
		require.Len(t, set.claim(t, 4), 4)
		for _, key := range full {
			set.parkBacklog(t, first, key, 500)
		}
		older := set.enqueue(t, "y1")
		younger := set.enqueue(t, "y2")
		require.Empty(t, set.claim(t, 2), "the job is full, so both park")

		// No sweep runs: the end of the run itself starts the next one.
		set.finish(t, last)
		assert.Equal(t, []string{"y1"}, set.releasedKeys(t), "one place, so one run: the oldest of the free keys")
		next := set.claim(t, 1)
		require.Len(t, next, 1)
		assert.Equal(t, older, next[0].ID)

		set.finish(t, older)
		next = set.claim(t, 1)
		require.Len(t, next, 1)
		assert.Equal(t, younger, next[0].ID)

		// The freed key has the oldest run of those that can start.
		set.enqueue(t, "y3")
		require.Empty(t, set.claim(t, 1))
		set.finish(t, first)
		assert.Equal(t, []string{"a"}, set.releasedKeys(t))
	})

	t.Run("RUNS-488 a raised job limit fills every free place and no key goes over its own", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-488"))
		set.setLimits(t, 1, 2)
		x := set.enqueue(t, "x")
		require.Len(t, set.claim(t, 1), 1)
		set.parkBacklog(t, x, "x", 1200)
		for _, key := range []string{"y", "y", "y", "", "", ""} {
			set.enqueue(t, key)
		}
		require.Empty(t, set.claim(t, 6))

		set.setLimits(t, 20, 2)

		assert.Equal(t, []string{"x", "y", "y", "", "", ""}, set.releasedKeys(t),
			"one more of x, two of y, and the runs with no key, which have no key limit")
	})

	t.Run("RUNS-489 a job with a key limit alone has a free key found by the sweep", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("project-runs-489"))
		set.setLimits(t, 0, 1)
		x := set.enqueue(t, "x")
		require.Len(t, set.claim(t, 1), 1)
		set.parkBacklog(t, x, "x", 1000)
		y := set.enqueue(t, "y")
		require.Len(t, set.claim(t, 1), 1)
		set.enqueue(t, "y")
		require.Empty(t, set.claim(t, 1))

		// A slot that goes with no release, as a trigger that gave up its park lock leaves it.
		_, err := testDB.Pool.Exec(set.ctx, `ALTER TABLE run_slots DISABLE TRIGGER USER`)
		require.NoError(t, err)
		enable := func() error {
			_, err := testDB.Pool.Exec(set.ctx, `ALTER TABLE run_slots ENABLE TRIGGER USER`)
			return err
		}
		t.Cleanup(func() { _ = enable() })
		set.finish(t, y)
		require.NoError(t, enable())
		require.Empty(t, set.releasedKeys(t))

		_, err = set.q.ReleaseParkedRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, []string{"y"}, set.releasedKeys(t))
	})
}
