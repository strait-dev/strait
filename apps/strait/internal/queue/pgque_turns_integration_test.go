//go:build integration

package queue_test

import (
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
)

// pastTheLookGap is longer than the longest pause between two looks ahead.
const pastTheLookGap = 60 * time.Millisecond

// newBacklog is a fixture whose project has n runs in a batch that the queue is claiming from. One
// of them is claimed.
func newBacklog(t *testing.T, n int) *sliceFixture {
	t.Helper()
	f := newSliceFixture(t)
	f.enqueue(t, f.job, samePriority(n, 9)...)
	first, err := f.queue.DequeueN(f.ctx, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	return f
}

func (f *sliceFixture) otherJob(t *testing.T) *domain.Job {
	t.Helper()
	return mustCreateJob(t, f.ctx, mustStore(t), testutil.ID("project-quiet"))
}

// claimAfterGap claims up to n runs when the next look ahead is due.
func (f *sliceFixture) claimAfterGap(t *testing.T, n int) []string {
	t.Helper()
	time.Sleep(pastTheLookGap)
	runs, err := f.queue.DequeueN(f.ctx, n)
	require.NoError(t, err)
	return claimedIDs(runs)
}

func (f *sliceFixture) started(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(f.ctx, `SELECT count(*) FROM run_attempts`).Scan(&n))
	return n
}

func TestPgQueTurns_ABacklogDoesNotHoldUpOtherProjects(t *testing.T) {
	t.Run("RUNS-449 the projects of one batch take turns, whatever their priorities", func(t *testing.T) {
		f := newSliceFixture(t)
		f.enqueue(t, f.job, samePriority(200, 9)...)
		quiet := f.enqueue(t, f.otherJob(t), 1, 1)
		claimed, err := f.queue.DequeueN(f.ctx, 4)
		require.NoError(t, err)
		assert.Subset(t, claimedIDs(claimed), quiet)
	})

	t.Run("RUNS-450 a run queued while a backlog is claimed is in the next claim after the gap", func(t *testing.T) {
		f := newBacklog(t, 200)
		quiet := f.enqueue(t, f.otherJob(t), 1)
		assert.Subset(t, f.claimAfterGap(t, 3), quiet)
		assert.True(t, f.batchIsOpen(t), "its event is still behind the batch")
	})

	t.Run("RUNS-451 the event of a run found ahead is read later and starts nothing twice", func(t *testing.T) {
		f := newBacklog(t, 200)
		quiet := f.enqueue(t, f.otherJob(t), samePriority(15, 1)...)
		time.Sleep(pastTheLookGap)
		got := f.drain(t, 214, 20, 4, f.queue, f.otherProcess())
		assert.Len(t, got, 214)
		assert.Subset(t, got, quiet)
		assert.Empty(t, f.claimAfterGap(t, 20))
		assert.Equal(t, 215, f.started(t), "every run was started once")
		assert.Zero(t, f.delayed(t))
	})

	t.Run("RUNS-451 a run found ahead by a process that dies is claimed by the next one", func(t *testing.T) {
		f := newBacklog(t, 50)
		quiet := f.enqueue(t, f.otherJob(t), samePriority(10, 1)...)
		before := f.claimAfterGap(t, 2)
		require.Len(t, before, 2)

		// The next process knows only what the database holds.
		got := f.drain(t, 57, 20, 1, f.otherProcess())
		assert.Len(t, got, 57)
		assert.Subset(t, slices.Concat(before, got), quiet)
	})
}

func TestPgQueTurns_ALookTakesOnlyRunsThatCanStart(t *testing.T) {
	t.Run("RUNS-453 runs that may not start now are left out", func(t *testing.T) {
		f := newBacklog(t, 200)
		var left []string
		for _, change := range []string{
			`UPDATE jobs SET paused = true WHERE id = $1`,
			`UPDATE jobs SET enabled = false WHERE id = $1`,
			`UPDATE jobs SET dispatch_mode = 'worker' WHERE id = $1`,
			`UPDATE runs SET next_retry_at = now() + interval '1 hour' WHERE definition_id = $1`,
			`UPDATE runs SET expires_at = now() - interval '1 second' WHERE definition_id = $1`,
		} {
			job := f.otherJob(t)
			left = append(left, f.enqueue(t, job, 1)...)
			tag, err := testDB.Pool.Exec(f.ctx, change, job.ID)
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected(), change)
		}
		claimed := f.claimAfterGap(t, 20)
		assert.Len(t, claimed, 20)
		for _, run := range left {
			assert.NotContains(t, claimed, run)
		}
	})

	t.Run("RUNS-453 a limit holds for runs found ahead, and a released one is found", func(t *testing.T) {
		f := newBacklog(t, 200)
		limited := f.otherJob(t)
		_, err := testDB.Pool.Exec(f.ctx, `UPDATE jobs SET max_concurrency = 1 WHERE id = $1`, limited.ID)
		require.NoError(t, err)
		runs := f.enqueue(t, limited, samePriority(4, 1)...)
		running := func() []string {
			rows, err := testDB.Pool.Query(f.ctx, `SELECT run_id::text FROM run_slots WHERE definition_id = $1`, limited.ID)
			require.NoError(t, err)
			ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			return ids
		}

		f.claimAfterGap(t, 20)
		first := running()
		require.Len(t, first, 1)
		require.Contains(t, runs, first[0])
		f.claimAfterGap(t, 20)
		require.Equal(t, first, running(), "the job has no room")

		require.NoError(t, mustStore(t).UpdateRunStatus(f.ctx, first[0], domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now()}))
		f.claimAfterGap(t, 20)
		second := running()
		require.Len(t, second, 1)
		assert.NotEqual(t, first, second)
		assert.True(t, f.batchIsOpen(t), "the event of the release is still behind the batch")
	})
}

// Postgres keeps the plan it makes for a prepared statement on a new database. The plan of the look
// ahead has to step through its indexes whatever the statistics were then: others cost the same on a
// small table, and with one of them a look reads every run of a project, or joins every job to every
// job with runs.
func TestLookAheadUsesItsIndexesWhenPlannedOnASmallDatabase(t *testing.T) {
	f := newSliceFixture(t)
	for _, tc := range []struct{ name, change string }{
		{"DB-162 tables that were never analyzed", `SELECT 1`},
		{"DB-162 tables analyzed while they are empty", `TRUNCATE runs, run_parked CASCADE`},
		{"DB-162 tables analyzed while they hold a few rows", `
			INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation, priority, run_created_at, queue_name, payload, released_at)
			SELECT id, project_id, definition_id, '', ready_generation, priority, created_at, 'queue', '{}', now() FROM runs LIMIT 20`},
		{"DB-162 tables analyzed after their rows were deleted", `DELETE FROM runs`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.enqueue(t, f.job, samePriority(runsAtFirstAnalyze, 1)...)
			_, err := testDB.Pool.Exec(f.ctx, tc.change)
			require.NoError(t, err)
			if tc.change != `SELECT 1` {
				_, err = testDB.Pool.Exec(f.ctx, `ANALYZE runs, jobs, run_parked`)
				require.NoError(t, err)
			}
			plan := genericPlan(t, f.ctx, testDB.Pool, queue.LookSQLForTest, queue.LookIndexOnlySQLForTest)
			reads := regexp.MustCompile(`Scan(?: using (\w+))? on (\w+)`).FindAllStringSubmatch(plan, -1)
			used := map[string][]string{}
			for _, read := range reads {
				if !slices.Contains(used[read[2]], read[1]) {
					used[read[2]] = append(used[read[2]], read[1])
				}
			}
			assert.ElementsMatch(t, []string{"idx_runs_live", "runs_pkey"}, used["runs"], plan)
			assert.Equal(t, []string{"jobs_pkey"}, used["jobs"], plan)
			assert.Contains(t, used["run_parked"], "idx_run_parked_released", plan)
			assert.Regexp(t, `using jobs_pkey on jobs j\n\s+Index Cond: \(id = l\.definition_id\)`, plan)
			assert.Regexp(t, `using runs_pkey on runs \w+\n\s+Index Cond: \(id = p\.run_id\)`, plan)
			assert.NotContains(t, plan, "Sort", plan)
		})
	}
}
