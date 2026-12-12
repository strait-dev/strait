//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
)

type promoterEnqueuer interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
}

func setupForPromoter(t *testing.T) (*testutil.TestDB, *store.Queries, promoterEnqueuer) {
	t.Helper()
	ctx := context.Background()
	tdb := getTestDB(t)
	intTestClean(t, ctx)
	st := store.New(tdb.Pool)
	q := intTestQueue(t)
	return tdb, st, q
}

func createJobAndQueuedRuns(t *testing.T, st *store.Queries, q promoterEnqueuer, n int, priority int, ageBackdate time.Duration) []*domain.JobRun {
	t.Helper()
	ctx := context.Background()
	job := &domain.Job{
		ID:          uuid.Must(uuid.NewV7()).String(),
		ProjectID:   testutil.ID("promoter-test-" + uuid.Must(uuid.NewV7()).String()),
		Name:        "promoter-job",
		Slug:        "promoter-job-" + uuid.Must(uuid.NewV7()).String()[:8],
		EndpointURL: "https://example.com/x",
		MaxAttempts: 3,
		TimeoutSecs: 60,
		Enabled:     true,
	}
	require.NoError(t, st.CreateJob(ctx,
		job))

	runs := make([]*domain.JobRun, 0, n)
	for range n {
		r := &domain.JobRun{
			ID:        uuid.Must(uuid.NewV7()).String(),
			JobID:     job.ID,
			ProjectID: job.ProjectID,
			Priority:  priority,
		}
		require.NoError(t, q.Enqueue(ctx, r))

		runs = append(runs, r)
	}
	return runs
}

func TestPriorityPromoter_PromotesAgedRuns(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	tdb, st, q := setupForPromoter(t)
	ctx := context.Background()

	runs := createJobAndQueuedRuns(t, st, q, 5, 10, 0)

	// Backdate the rows so they are older than the threshold.
	for _, r := range runs {
		_, err := tdb.Pool.Exec(ctx, `
			UPDATE runs SET created_at = NOW() - INTERVAL '10 minutes' WHERE id = $1
		`, r.ID)
		require.NoError(t, err)
	}

	p := scheduler.NewPriorityPromoter(tdb.Pool, scheduler.PriorityPromoterConfig{
		AgeThreshold: 5 * time.Minute,
		MaxPriority:  100,
		BatchLimit:   1000,
	})
	// Use the unexported runOnce via a helper: run the full Run for a tick
	// then cancel.
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	concWG.Go(func() {
		p.Job().Run(runCtx)
		close(done)
	})
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-done

	var minPriority, maxPriority int
	require.NoError(t, tdb.Pool.QueryRow(ctx,
		`SELECT MIN(priority), MAX(priority) FROM runs WHERE definition_id = $1`, runs[0].JobID,
	).Scan(&minPriority, &maxPriority))
	assert.Equal(t, 11, minPriority)
	assert.Equal(t, 11, maxPriority)
}

func TestPriorityPromoter_RespectsCeiling(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	tdb, st, q := setupForPromoter(t)
	ctx := context.Background()

	runs := createJobAndQueuedRuns(t, st, q, 3, 1000, 0)
	// Backdate them.
	for _, r := range runs {
		_, err := tdb.Pool.Exec(ctx, `UPDATE runs SET created_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, r.ID)
		require.NoError(t, err)
	}

	p := scheduler.NewPriorityPromoter(tdb.Pool, scheduler.PriorityPromoterConfig{
		AgeThreshold: time.Second,
		MaxPriority:  1000,
		BatchLimit:   100,
	})
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	concWG.Go(func() {
		p.Job().Run(runCtx)
		close(done)
	})
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-done

	var maxPri int
	require.NoError(t, tdb.Pool.
		QueryRow(
			ctx, `SELECT MAX(priority) FROM runs WHERE definition_id = $1`,

			runs[0].JobID).
		Scan(&maxPri))
	assert.Equal(t, 1000, maxPri)
}

func TestPriorityPromoter_DoesNotTouchFresh(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	tdb, st, q := setupForPromoter(t)
	ctx := context.Background()

	runs := createJobAndQueuedRuns(t, st, q, 5, 10, 0)

	p := scheduler.NewPriorityPromoter(tdb.Pool, scheduler.PriorityPromoterConfig{
		AgeThreshold: 1 * time.Hour, // nothing is this old
		MaxPriority:  1000,
		BatchLimit:   100,
	})
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	concWG.Go(func() {
		p.Job().Run(runCtx)
		close(done)
	})
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-done

	var maxPri int
	require.NoError(t, tdb.Pool.
		QueryRow(
			ctx, `SELECT MAX(priority) FROM runs WHERE definition_id = $1`,

			runs[0].JobID).
		Scan(&maxPri))
	assert.Equal(t, 10, maxPri)
}

func TestPriorityPromoter_StarvedLowPriorityEventuallyDequeued(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	tdb, st, q := setupForPromoter(t)
	ctx := context.Background()

	// Create 5 high-priority fresh runs and 1 low-priority old run.
	highRuns := createJobAndQueuedRuns(t, st, q, 5, 100, 0)
	_ = highRuns
	// Use the same job for the old run so dequeue order is deterministic.
	// Rather than reusing, just create another job to keep isolation clean.
	oldRuns := createJobAndQueuedRuns(t, st, q, 1, 1, 0)
	// Backdate the low-priority one.
	_, err := tdb.Pool.Exec(ctx, `UPDATE runs SET created_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, oldRuns[0].ID)
	require.NoError(t, err)

	// Run the promoter enough times to bump the low-priority run above the
	// high-priority ones. With BatchLimit=1000 and MaxPriority=200 we need
	// at most 100 ticks.
	p := scheduler.NewPriorityPromoter(tdb.Pool, scheduler.PriorityPromoterConfig{
		AgeThreshold: 5 * time.Minute,
		MaxPriority:  200,
		BatchLimit:   1000,
		Interval:     5 * time.Millisecond,
	})
	runCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	done := make(chan struct{})
	concWG.Go(func() {
		p.Job().Run(runCtx)
		close(done)
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var pri int
		require.NoError(t, tdb.Pool.
			QueryRow(
				ctx, `SELECT priority FROM runs WHERE id = $1`,

				oldRuns[0].ID).Scan(
			&pri))

		if pri > 100 {
			cancel()
			<-done
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.Fail(t,

		"starved run did not get promoted above high-priority runs in time")
}

// TestPriorityPromoter_MovesParkedRuns pins that a parked run is released in the
// order of its promoted priority.
func TestPriorityPromoter_MovesParkedRuns(t *testing.T) {
	tdb, st, q := setupForPromoter(t)
	ctx := context.Background()
	runs := createJobAndQueuedRuns(t, st, q, 1, 3, 0)
	run := runs[0]
	_, err := tdb.Pool.Exec(ctx, `UPDATE runs SET created_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, run.ID)
	require.NoError(t, err)
	_, err = tdb.Pool.Exec(ctx, `
		INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation,
		                        priority, run_created_at, queue_name, payload)
		SELECT id, project_id, definition_id, '', ready_generation, priority, created_at, 'q', '{}'
		FROM runs WHERE id = $1`, run.ID)
	require.NoError(t, err)
	promoter := scheduler.NewPriorityPromoter(tdb.Pool, scheduler.PriorityPromoterConfig{
		AgeThreshold: time.Minute, MaxPriority: 10, BatchLimit: 10, Interval: 10 * time.Millisecond,
	})
	runCtx, cancel := context.WithCancel(ctx)
	var wg conc.WaitGroup
	wg.Go(func() { promoter.Job().Run(runCtx) })
	defer wg.Wait()
	defer cancel()

	require.Eventually(t, func() bool { return promoter.RowsPromoted() >= 7 }, 5*time.Second, 10*time.Millisecond)

	var stored, parked int
	require.NoError(t, tdb.Pool.QueryRow(ctx, `
		SELECT r.priority, p.priority FROM runs r JOIN run_parked p ON p.run_id = r.id WHERE r.id = $1`,
		run.ID).Scan(&stored, &parked))
	assert.Equal(t, 10, stored)
	assert.Equal(t, 10, parked)
}
