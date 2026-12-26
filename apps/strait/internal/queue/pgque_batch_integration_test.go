//go:build integration

package queue_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
)

// sliceFixture is a queue whose background ticker does not run, so its events stay in
// the batches the test makes.
type sliceFixture struct {
	ctx   context.Context //nolint:containedctx // a fixture of one test
	queue *queue.PgQueQueue
	// config is what another process of the same consumer is built with.
	config queue.PgQueConfig
	job    *domain.Job
}

// otherProcess is the queue of a second process, which keeps batches of its own in memory.
func (f *sliceFixture) otherProcess() *queue.PgQueQueue {
	return queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), f.config)
}

// delayed is how many events wait for their redelivery.
func (f *sliceFixture) delayed(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(f.ctx, `SELECT count(*) FROM pgque.retry_queue`).Scan(&n))
	return n
}

func newSliceFixture(t *testing.T) *sliceFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	mustClean(t, ctx)
	return newSliceFixtureOn(t, ctx, testDB.Pool)
}

func newSliceFixtureOn(t *testing.T, ctx context.Context, db *pgxpool.Pool) *sliceFixture {
	t.Helper()
	f := &sliceFixture{
		ctx: ctx,
		config: queue.PgQueConfig{
			TickInterval: time.Hour,
			ConsumerName: "slices-" + newID(),
			// Larger than every batch here, so a claim never looks for a second one.
			ReceiveWindow: 10_000,
		},
		job: mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-slices")),
	}
	f.queue = queue.NewPgQueQueue(db, queue.NewPostgresRunWriter(db), f.config)
	require.NoError(t, f.queue.PrepareRouteForJob(ctx, f.job))
	return f
}

// enqueue adds one run per priority and returns their ids.
func (f *sliceFixture) enqueue(t *testing.T, job *domain.Job, priorities ...int) []string {
	t.Helper()
	runs := make([]*domain.JobRun, len(priorities))
	ids := make([]string, len(priorities))
	for i, priority := range priorities {
		runs[i] = &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Priority: priority}
		ids[i] = runs[i].ID
	}
	inserted, err := f.queue.EnqueueBatch(f.ctx, runs)
	require.NoError(t, err)
	require.EqualValues(t, len(runs), inserted)
	return ids
}

func (f *sliceFixture) batchIsOpen(t *testing.T) bool {
	t.Helper()
	var open bool
	require.NoError(t, testDB.Pool.QueryRow(f.ctx, `
		SELECT s.sub_batch IS NOT NULL FROM pgque.subscription s
		JOIN pgque.queue q ON q.queue_id = s.sub_queue
		JOIN pgque.consumer c ON c.co_id = s.sub_consumer
		WHERE q.queue_name = $1 AND c.co_name LIKE 'slices-%'
		ORDER BY s.sub_active DESC LIMIT 1`, httpQueueName()).Scan(&open))
	return open
}

func samePriority(n, priority int) []int { return slices.Repeat([]int{priority}, n) }

// heldClaim is a claim stopped at the lock of one of its runs.
type heldClaim struct {
	runs []domain.JobRun
	err  error
}

// waitForBlockedClaims waits until want claim statements wait for a lock.
func (f *sliceFixture) waitForBlockedClaims(t *testing.T, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := testDB.Pool.QueryRow(f.ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%WITH input AS (%eligible AS%'`).Scan(&waiting)
		return err == nil && waiting == want
	}, 10*time.Second, 5*time.Millisecond, "%d claims wait for a locked run", want)
}

// holdClaim locks run in another transaction and starts a claim of n runs that has to
// wait for it. release lets the claim go on.
func (f *sliceFixture) holdClaim(t *testing.T, ctx context.Context, run string, n int) (result <-chan heldClaim, release func()) {
	t.Helper()
	tx, err := testDB.Pool.Begin(f.ctx)
	require.NoError(t, err)
	_, err = tx.Exec(f.ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, run)
	require.NoError(t, err)
	release = sync.OnceFunc(func() { _ = tx.Rollback(context.WithoutCancel(f.ctx)) })
	t.Cleanup(release)

	done := make(chan heldClaim, 1)
	go func() {
		runs, err := f.queue.DequeueN(ctx, n)
		done <- heldClaim{runs: runs, err: err}
	}()
	f.waitForBlockedClaims(t, 1)
	return done, release
}

// drain claims n runs at a time, with consumers claims at once on each queue, until want runs
// were claimed in all.
func (f *sliceFixture) drain(t *testing.T, want, n, consumers int, queues ...*queue.PgQueQueue) []string {
	t.Helper()
	var mu sync.Mutex
	var got []string
	_, err := tick.RunAll(f.ctx, tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
		for _, q := range queues {
			for range consumers {
				g.Go("claims", func(ctx context.Context) (tick.None, error) {
					for {
						runs, err := q.DequeueN(ctx, n)
						if err != nil {
							return tick.None{}, err
						}
						mu.Lock()
						got = append(got, claimedIDs(runs)...)
						done := len(got) >= want
						mu.Unlock()
						if done {
							return tick.None{}, nil
						}
					}
				})
			}
		}
		return tick.None{}, nil
	})
	require.NoError(t, err)
	return got
}

func TestPgQueSlices_ConcurrentClaimsOfOneBatchAreDisjoint(t *testing.T) {
	t.Run("RUNS-370 a claim that is stuck does not keep the rest of its batch from another claim", func(t *testing.T) {
		f := newSliceFixture(t)
		high := f.enqueue(t, f.job, samePriority(10, 9)...)
		low := f.enqueue(t, f.job, samePriority(30, 1)...)

		first, release := f.holdClaim(t, f.ctx, high[0], 10)
		rest, err := f.queue.DequeueN(f.ctx, 30)
		require.NoError(t, err)
		assert.ElementsMatch(t, low, claimedIDs(rest))
		assert.True(t, f.batchIsOpen(t), "the batch is not acked while a slice of it is out")

		release()
		held := <-first
		require.NoError(t, held.err)
		assert.ElementsMatch(t, high, claimedIDs(held.runs))
		assert.False(t, f.batchIsOpen(t), "the last slice to finish acks the batch")
	})

	t.Run("RUNS-371 eight consumers drain one batch with no run claimed twice and none lost", func(t *testing.T) {
		f := newSliceFixture(t)
		want := f.enqueue(t, f.job, samePriority(600, 1)...)

		got := f.drain(t, len(want), 25, 8, f.queue)
		assert.Len(t, got, len(want))
		assert.ElementsMatch(t, want, got)
		assert.False(t, f.batchIsOpen(t))

		again, err := f.queue.DequeueN(f.ctx, 25)
		require.NoError(t, err)
		assert.Empty(t, again)
	})
}

func TestPgQueSlices_PriorityOrderHoldsAcrossSlices(t *testing.T) {
	t.Run("RUNS-372 slices of one batch come highest priority first, then oldest first", func(t *testing.T) {
		f := newSliceFixture(t)
		priorities := make([]int, 200)
		for i := range priorities {
			priorities[i] = i * 7 % 10
		}
		f.enqueue(t, f.job, priorities...)
		rows, err := testDB.Pool.Query(f.ctx, `
			SELECT id::text FROM runs WHERE definition_id = $1 ORDER BY priority DESC, created_at, id`, f.job.ID)
		require.NoError(t, err)
		want, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)

		var got []string
		for len(got) < len(want) {
			runs, err := f.queue.DequeueN(f.ctx, 15)
			require.NoError(t, err)
			require.NotEmpty(t, runs)
			got = append(got, claimedIDs(runs)...)
		}
		assert.Equal(t, want, got)
	})
}

func TestPgQueSlices_TwoProcessesShareABatch(t *testing.T) {
	t.Run("RUNS-381 a claim that loses its runs to another process takes the next ones and delays none", func(t *testing.T) {
		f := newSliceFixture(t)
		want := f.enqueue(t, f.job, samePriority(100, 1)...)
		other := f.otherProcess()
		first, err := f.queue.DequeueN(f.ctx, 10)
		require.NoError(t, err)
		require.Len(t, first, 10)

		// The next run to claim is locked, so the claims of both processes pick it and wait.
		var next string
		require.NoError(t, testDB.Pool.QueryRow(f.ctx, `
			SELECT id::text FROM runs WHERE state = 'queued' ORDER BY priority DESC, created_at, id LIMIT 1`).Scan(&next))
		held, release := f.holdClaim(t, f.ctx, next, 10)
		theirs := make(chan heldClaim, 1)
		go func() {
			runs, err := other.DequeueN(f.ctx, 10)
			theirs <- heldClaim{runs: runs, err: err}
		}()
		f.waitForBlockedClaims(t, 2)
		release()

		ours, others := <-held, <-theirs
		require.NoError(t, ours.err)
		require.NoError(t, others.err)
		assert.Len(t, ours.runs, 10)
		assert.Len(t, others.runs, 10)
		assert.Zero(t, f.delayed(t), "no event is returned for a run that can be claimed")

		got := slices.Concat(claimedIDs(first), claimedIDs(ours.runs), claimedIDs(others.runs))
		got = append(got, f.drain(t, len(want)-len(got), 10, 1, f.queue, other)...)
		assert.ElementsMatch(t, want, got)
	})

	t.Run("RUNS-381 two processes with four consumers each claim every run once", func(t *testing.T) {
		f := newSliceFixture(t)
		want := f.enqueue(t, f.job, samePriority(1500, 1)...)
		got := f.drain(t, len(want), 25, 4, f.queue, f.otherProcess())
		assert.ElementsMatch(t, want, got)
		assert.Zero(t, f.delayed(t))
	})
}

func TestPgQueSlices_AFailedSliceReturnsItsEvents(t *testing.T) {
	t.Run("RUNS-373 the events of a claim that failed are the next ones claimed", func(t *testing.T) {
		f := newSliceFixture(t)
		high := f.enqueue(t, f.job, samePriority(10, 9)...)
		low := f.enqueue(t, f.job, samePriority(20, 1)...)

		claimCtx, fail := context.WithCancel(f.ctx)
		first, release := f.holdClaim(t, claimCtx, high[0], 10)
		others, err := f.queue.DequeueN(f.ctx, 5)
		require.NoError(t, err)
		require.Len(t, others, 5)
		fail()
		require.Error(t, (<-first).err)
		// The server drops the claim before the run is unlocked, so it cannot commit.
		f.waitForBlockedClaims(t, 0)
		release()

		next, err := f.queue.DequeueN(f.ctx, 10)
		require.NoError(t, err)
		assert.ElementsMatch(t, high, claimedIDs(next), "in their place, ahead of the lower priority")
		rest, err := f.queue.DequeueN(f.ctx, 100)
		require.NoError(t, err)
		assert.ElementsMatch(t, low, append(claimedIDs(others), claimedIDs(rest)...))
	})
}

func TestPgQueSlices_ABlockedFrontDoesNotHideTheRunsBehindIt(t *testing.T) {
	t.Run("RUNS-374 a claim of one run gets past a backlog that a limit holds back", func(t *testing.T) {
		f := newSliceFixture(t)
		limited := mustCreateJob(t, f.ctx, mustStore(t), f.job.ProjectID)
		_, err := testDB.Pool.Exec(f.ctx, `UPDATE jobs SET max_concurrency = 1 WHERE id = $1`, limited.ID)
		require.NoError(t, err)
		f.enqueue(t, limited, samePriority(200, 9)...)
		behind := f.enqueue(t, f.job, 1)

		first, err := f.queue.DequeueN(f.ctx, 1)
		require.NoError(t, err)
		require.Len(t, first, 1)
		require.Equal(t, limited.ID, first[0].JobID)

		second, err := f.queue.DequeueN(f.ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, behind, claimedIDs(second))
		var parked int
		require.NoError(t, testDB.Pool.QueryRow(f.ctx, `SELECT count(*) FROM run_parked`).Scan(&parked))
		assert.Equal(t, 199, parked, "every run the limit holds back is parked")
	})
}

func TestPgQueSlices_AProjectClaimLeavesOtherProjectsInTheBatch(t *testing.T) {
	t.Run("RUNS-375 a claim for one project takes its runs and delays nobody else's", func(t *testing.T) {
		f := newSliceFixture(t)
		other := mustCreateJob(t, f.ctx, mustStore(t), testutil.ID("project-slices-other"))
		theirs := f.enqueue(t, other, samePriority(60, 9)...)
		ours := f.enqueue(t, f.job, samePriority(5, 1)...)

		claimed, err := f.queue.DequeueNByProject(f.ctx, 10, f.job.ProjectID)
		require.NoError(t, err)
		assert.ElementsMatch(t, ours, claimedIDs(claimed))
		assert.Zero(t, f.delayed(t))

		claimed, err = f.queue.DequeueNByProject(f.ctx, 60, other.ProjectID)
		require.NoError(t, err)
		assert.ElementsMatch(t, theirs, claimedIDs(claimed))
	})
}

func TestPgQueSlices_PartitionsOfOneProcess(t *testing.T) {
	t.Run("RUNS-382 a partition asked first does not delay the runs of the next one", func(t *testing.T) {
		f := newSliceFixture(t)
		other := mustCreateJob(t, f.ctx, mustStore(t), testutil.ID("project-slices-other"))
		f.config.Partitions = []string{f.job.ProjectID, other.ProjectID}
		q := f.otherProcess()
		theirs := f.enqueue(t, other, samePriority(5, 1)...)

		for range 2 {
			claimed, err := q.DequeueNByProject(f.ctx, 10, f.job.ProjectID)
			require.NoError(t, err)
			require.Empty(t, claimed)
		}
		assert.Zero(t, f.delayed(t))
		assert.True(t, f.batchIsOpen(t))

		claimed, err := q.DequeueNByProject(f.ctx, 10, other.ProjectID)
		require.NoError(t, err)
		assert.ElementsMatch(t, theirs, claimedIDs(claimed))
		assert.False(t, f.batchIsOpen(t))
	})

	t.Run("RUNS-382 the runs of a project that no claim here serves do not hold back later ones", func(t *testing.T) {
		f := newSliceFixture(t)
		stranger := mustCreateJob(t, f.ctx, mustStore(t), testutil.ID("project-slices-stranger"))
		f.config.Partitions = []string{f.job.ProjectID}
		q := f.otherProcess()
		f.enqueue(t, stranger, samePriority(5, 1)...)
		require.NoError(t, f.queue.ForceTick(f.ctx, "http"))
		ours := f.enqueue(t, f.job, 1)

		claimed, err := q.DequeueNByProject(f.ctx, 10, f.job.ProjectID)
		require.NoError(t, err)
		assert.Equal(t, ours, claimedIDs(claimed))
		assert.Equal(t, 5, f.delayed(t), "they are redelivered for the process that serves them")
	})
}

func TestPgQueReceive_UnreadTicksNeedNoForcedTick(t *testing.T) {
	t.Run("RUNS-376 ticks already made are read without another, and a later event is still found", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		mustClean(t, ctx)
		config, err := pgxpool.ParseConfig(testDB.ConnStr)
		require.NoError(t, err)
		tracer := &roundTripTracer{}
		config.ConnConfig.Tracer = tracer
		traced, err := pgxpool.NewWithConfig(ctx, config)
		require.NoError(t, err)
		t.Cleanup(traced.Close)
		f := newSliceFixtureOn(t, ctx, traced)
		ticks := func() int {
			queries, _ := tracer.seen()
			return len(slices.DeleteFunc(queries, func(sql string) bool { return !strings.Contains(sql, "queue_force_tick(") }))
		}

		want := make([]string, 0, 8)
		for range 4 {
			want = append(want, f.enqueue(t, f.job, 1, 1)...)
			require.NoError(t, f.queue.ForceTick(ctx, "http"))
		}
		tracer.reset()
		claimed, err := f.queue.DequeueN(ctx, 8)
		require.NoError(t, err)
		assert.ElementsMatch(t, want, claimedIDs(claimed), "one claim reads the four batches")
		assert.Equal(t, 1, ticks())

		late := f.enqueue(t, f.job, 1)
		claimed, err = f.queue.DequeueN(ctx, 8)
		require.NoError(t, err)
		assert.Equal(t, late, claimedIDs(claimed))
	})
}
