//go:build integration

package queue_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPgQue_ConcurrentFirstEnqueuesForANewProjectAllSucceed pins RUNS-288: the
// first triggers for a project each ensure its PgQue queue, and several engine
// processes do that at once. pgque.create_queue is check-then-insert, so
// without a lock the loser of the race fails its trigger.
func TestPgQue_ConcurrentFirstEnqueuesForANewProjectAllSucceed(t *testing.T) {
	t.Run("RUNS-288 concurrent first triggers for a new project all succeed and share one queue", func(t *testing.T) {
		const processes = 12
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("project-pgque-first-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)

		// One queue per process: each has its own route cache, as separate
		// engine processes do, so none can skip the create on a cache hit.
		queues := make([]interface {
			Enqueue(context.Context, *domain.JobRun) error
		}, processes)
		for i := range queues {
			queues[i] = mustPgQueQueue(t)
		}

		start := make(chan struct{})
		errs := make([]error, processes)
		var wg sync.WaitGroup
		for i := range queues {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = queues[i].Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID})
			}()
		}
		close(start)
		wg.Wait()

		for i, err := range errs {
			assert.NoError(t, err, "process %d failed its first enqueue", i)
		}

		var routes, queuesCreated int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(DISTINCT r.route_key), count(DISTINCT q.queue_name)
			FROM strait_pgque_routes r
			JOIN pgque.queue q ON q.queue_name = r.queue_name`).Scan(&routes, &queuesCreated))
		assert.Equal(t, 1, routes, "the project must have exactly one route")
		assert.Equal(t, 1, queuesCreated, "the project must have exactly one PgQue queue")
	})
}
