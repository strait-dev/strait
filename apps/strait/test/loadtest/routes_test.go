//go:build loadtest && integration

package loadtest

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

const (
	queueBatchSize          = 500
	queueEnqueueConcurrency = 8
	queueDequeueConsumers   = 4
	queueDequeueBatch       = 100 // MAX_DEQUEUE_BATCH_SIZE default
	queueDequeueTimeout     = 5 * time.Minute
	queueEmptyPollBackoff   = 10 * time.Millisecond
	// queueQuietPolls is how many empty polls in a row, across all consumers,
	// prove the queue is drained. A repeat of an event is only visible if the
	// consumers keep polling after the last distinct run arrives.
	queueQuietPolls = 20
)

// TestP0QueueThroughput measures the PgQue ready-event log on its own, with no
// server and no dispatch: single, concurrent, and batch enqueue, then
// concurrent batch dequeue of every enqueued run.
func TestP0QueueThroughput(t *testing.T) {
	tier := p0TierFromEnv()

	t.Run("LOAD-025 enqueue and dequeue throughput of the ready-event log", func(t *testing.T) {
		projectID := newProject(t)
		ctx := context.Background()
		jobID := seedJob(t, projectID)

		single := tier.QueueRuns / 4
		concurrent := tier.QueueRuns / 4
		batch := tier.QueueRuns - single - concurrent

		start := time.Now()
		for i := range single {
			require.NoError(t, testQueue.Enqueue(ctx, queueRun(jobID, projectID, i)))
		}
		singleDur := time.Since(start)

		var enqueueFailures atomic.Int64
		start = time.Now()
		p := tasks.Limit(t, queueEnqueueConcurrency)
		for i := range concurrent {
			p.Go(func() {
				if err := testQueue.Enqueue(ctx, queueRun(jobID, projectID, single+i)); err != nil {
					enqueueFailures.Add(1)
				}
			})
		}
		p.Wait()
		concurrentDur := time.Since(start)

		start = time.Now()
		for offset := 0; offset < batch; offset += queueBatchSize {
			n := min(queueBatchSize, batch-offset)
			runs := make([]*domain.JobRun, n)
			for i := range runs {
				runs[i] = queueRun(jobID, projectID, single+concurrent+offset+i)
			}
			inserted, err := testQueue.EnqueueBatch(ctx, runs)
			require.NoError(t, err)
			require.EqualValues(t, n, inserted)
		}
		batchDur := time.Since(start)

		total := tier.QueueRuns - int(enqueueFailures.Load())
		seen, duplicates, dequeueDur := dequeueAll(t, total)

		rate := func(n int, d time.Duration) float64 { return float64(n) / d.Seconds() }
		t.Logf("LOAD-025 %s enqueue single=%.0f/s concurrent(%d)=%.0f/s batch(%d)=%.0f/s; dequeue(%d consumers x %d)=%.0f/s dequeued=%d/%d duplicates=%d",
			tier.Name, rate(single, singleDur), queueEnqueueConcurrency, rate(concurrent, concurrentDur),
			queueBatchSize, rate(batch, batchDur), queueDequeueConsumers, queueDequeueBatch,
			rate(seen, dequeueDur), seen, total, duplicates)
		recordP0Result(t, "load-025-queue-throughput", map[string]any{
			"runs":                       tier.QueueRuns,
			"enqueue_single_per_sec":     rate(single, singleDur),
			"enqueue_concurrent_per_sec": rate(concurrent, concurrentDur),
			"enqueue_concurrency":        queueEnqueueConcurrency,
			"enqueue_batch_per_sec":      rate(batch, batchDur),
			"enqueue_batch_size":         queueBatchSize,
			"enqueue_failures":           enqueueFailures.Load(),
			"dequeue_per_sec":            rate(seen, dequeueDur),
			"dequeue_consumers":          queueDequeueConsumers,
			"dequeue_batch_size":         queueDequeueBatch,
			"dequeued":                   seen,
			"dequeue_duplicates":         duplicates,
		})

		assert.Zero(t, enqueueFailures.Load())
		assert.Equal(t, total, seen, "every enqueued run is dequeued")
		assert.Zero(t, duplicates, "no run is dequeued twice")
	})
}

func queueRun(jobID, projectID string, i int) *domain.JobRun {
	return &domain.JobRun{
		ID:            newID(),
		JobID:         jobID,
		ProjectID:     projectID,
		Attempt:       1,
		Payload:       json.RawMessage(fmt.Sprintf(`{"i":%d}`, i)),
		Priority:      1,
		ExecutionMode: domain.ExecutionModeHTTP,
		TriggeredBy:   domain.TriggerManual,
	}
}

// dequeueAll drains the queue with concurrent batch consumers and returns the
// distinct runs seen, the repeats, and the time it took to see want distinct
// runs. Consumers keep polling after want is reached until queueQuietPolls
// empty polls in a row, so a run dequeued twice after the last distinct run is
// still counted.
func dequeueAll(t *testing.T, want int) (received, dups int, took time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), queueDequeueTimeout)
	defer cancel()

	var mu sync.Mutex
	seen := make(map[string]struct{}, want)
	duplicates := 0
	quiet := 0
	var reached time.Duration
	done := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) >= want && quiet >= queueQuietPolls
	}

	start := time.Now()
	// A failed consumer does not stop the others: the count of the runs they got is the result.
	_, err := tick.RunAll(ctx, tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
		for range queueDequeueConsumers {
			g.Go("dequeue", func(ctx context.Context) (tick.None, error) {
				for !done() {
					runs, err := testQueue.DequeueN(ctx, queueDequeueBatch)
					if err != nil {
						return tick.None{}, fmt.Errorf("dequeue: %w", err)
					}
					if len(runs) == 0 {
						mu.Lock()
						quiet++
						mu.Unlock()
						select {
						case <-ctx.Done():
							return tick.None{}, nil
						case <-time.After(queueEmptyPollBackoff):
						}
						continue
					}
					mu.Lock()
					quiet = 0
					for i := range runs {
						r := &runs[i]
						if _, dup := seen[r.ID]; dup {
							duplicates++
							continue
						}
						seen[r.ID] = struct{}{}
					}
					if reached == 0 && len(seen) >= want {
						reached = time.Since(start)
					}
					mu.Unlock()
				}
				return tick.None{}, nil
			})
		}
		return tick.None{}, nil
	})
	elapsed := time.Since(start)
	if ctx.Err() == nil {
		// A timed-out drain is reported by the caller's count assertion;
		// any other dequeue error fails here.
		require.NoError(t, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if reached != 0 {
		elapsed = reached
	}
	return len(seen), duplicates, elapsed
}
