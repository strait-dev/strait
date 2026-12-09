//go:build integration

package queue_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dropRouteQueues drops the queues the routes name when the test ends: a test that makes new
// queues on every run, repeated with -count, would otherwise fill the test database with their
// tables. The shared http queue stays, as other tests in the package send to it without
// creating it first.
func dropRouteQueues(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		_, err := testDB.Pool.Exec(context.Background(), `
			SELECT pgque.drop_queue(q.queue_name, true)
			FROM pgque.queue q WHERE q.queue_name IN (
				SELECT r.queue_name FROM strait_pgque_routes r WHERE r.route_key <> 'http')`)
		assert.NoError(t, err)
	})
}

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
		dropRouteQueues(t)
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
			require.NoError(t, err, "process %d failed its first enqueue", i)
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

// sharedConsumerQueues returns one queue per engine process of one deployment: each has its
// own route cache, and all use the same consumer name, which no queue knows yet.
func sharedConsumerQueues(n int, consumer string) []*queue.PgQueQueue {
	queues := make([]*queue.PgQueQueue, n)
	for i := range queues {
		queues[i] = queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  consumer,
			NackDelay:     10 * time.Millisecond,
			ReceiveWindow: 100,
		})
	}
	return queues
}

// TestPgQue_ConcurrentFirstSetupsShareOneConsumer covers the consumer name, which is unique
// across every queue: pgque.register_consumer looks for it and then inserts it.
func TestPgQue_ConcurrentFirstSetupsShareOneConsumer(t *testing.T) {
	const processes = 12
	for _, tc := range []struct {
		name      string
		queueName func(process int) string
		routes    int
	}{
		{
			name:      "RUNS-288 processes setting up the same queue register the consumer once",
			queueName: func(int) string { return "shared" },
			routes:    1,
		},
		{
			name:      "RUNS-288 processes setting up different queues register the consumer once",
			queueName: func(process int) string { return "own-" + strconv.Itoa(process) },
			routes:    processes,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			mustClean(t, ctx)
			dropRouteQueues(t)
			projectID := testutil.ID("project-pgque-consumer-" + newID())
			job := mustCreateJob(t, ctx, mustStore(t), projectID)
			consumer := "deployment-" + newID()
			queues := sharedConsumerQueues(processes, consumer)
			routeJob := func(process int) *domain.Job {
				return &domain.Job{
					ID: job.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, Queue: tc.queueName(process),
				}
			}
			// The queues exist already, made under another consumer name, so that only the
			// registration of the new one races: creating a queue is slow enough to hide it.
			earlier := sharedConsumerQueues(1, "earlier-"+newID())[0]
			for i := range queues {
				require.NoError(t, earlier.PrepareRouteForJob(ctx, routeJob(i)))
			}

			start := make(chan struct{})
			errs := make([]error, processes)
			var wg conc.WaitGroup
			for i := range queues {
				wg.Go(func() {
					<-start
					errs[i] = queues[i].PrepareRouteForJob(ctx, routeJob(i))
				})
			}
			close(start)
			wg.Wait()

			for i, err := range errs {
				require.NoError(t, err, "process %d failed to set up its queue", i)
			}
			var consumers, subscriptions int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT count(DISTINCT c.co_id), count(s.sub_queue)
				FROM pgque.consumer c JOIN pgque.subscription s ON s.sub_consumer = c.co_id
				WHERE c.co_name = $1`, consumer).Scan(&consumers, &subscriptions))
			assert.Equal(t, 1, consumers)
			assert.Equal(t, tc.routes, subscriptions)
		})
	}
}
