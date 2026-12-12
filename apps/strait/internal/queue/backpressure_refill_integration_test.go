//go:build integration

package queue_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/queue"
	"strait/internal/store"
)

// Two processes with background refills admit what one bucket row allows: its burst, and its rate
// for the time that passed.
func TestIntegration_BackgroundRefillsKeepTheBucketExact(t *testing.T) {
	const burst, rate, callers = 100, 200, 6
	ctx := context.Background()
	mustClean(t, ctx)
	projectID := newID()
	mustCreateJob(t, ctx, mustStore(t), projectID)

	refillCtx, stopRefills := context.WithCancel(ctx)
	var refills conc.WaitGroup
	processes := make([]*queue.Backpressure, 2)
	for i := range processes {
		processes[i] = queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
			DefaultMaxTokens: burst, DefaultRefillPerSec: rate, LocalLeaseSize: 8,
		}, true)
		refills.Go(func() { assert.NoError(t, processes[i].RunRefills(refillCtx)) })
	}

	t.Run("RUNS-441 two processes never admit more than the burst and the rate", func(t *testing.T) {
		defer refills.Wait()
		defer stopRefills()
		var admitted atomic.Int64
		began := time.Now()
		var running conc.WaitGroup
		for caller := range callers {
			running.Go(func() {
				for time.Since(began) < 2*time.Second {
					err := processes[caller%len(processes)].TryConsume(ctx, projectID)
					if errors.Is(err, queue.ErrEnqueueThrottled) {
						time.Sleep(2 * time.Millisecond)
						continue
					}
					if !assert.NoError(t, err) {
						return
					}
					admitted.Add(1)
				}
			})
		}
		running.Wait()
		allowed := burst + int64(rate*time.Since(began).Seconds())
		assert.LessOrEqual(t, admitted.Load(), allowed)
		assert.Greater(t, admitted.Load(), int64(burst), "the bucket was refilled meanwhile")
	})
}

// sqlOrder records the statements run under a context it marked, in order.
type sqlOrder struct {
	mu   sync.Mutex
	sent []string
}

type sqlOrderKey struct{}

var _ pgx.QueryTracer = (*sqlOrder)(nil)

func (o *sqlOrder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if ctx.Value(sqlOrderKey{}) != nil {
		o.mu.Lock()
		o.sent = append(o.sent, strings.Join(strings.Fields(data.SQL), " "))
		o.mu.Unlock()
	}
	return ctx
}

func (o *sqlOrder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// An enqueue that finds no lease takes it before its transaction, so it does not hold a connection
// and the row of its idempotency key while it waits for the bucket row.
func TestIntegration_EnqueueTakesItsLeaseBeforeItBegins(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	projectID := newID()
	job := mustCreateJob(t, ctx, mustStore(t), projectID)

	order := &sqlOrder{}
	cfg := testDB.Pool.Config()
	cfg.ConnConfig.Tracer = order
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	marked := context.WithValue(ctx, sqlOrderKey{}, true)

	for _, c := range []struct{ name, key string }{{"a run with a key", "key-1"}, {"a run without a key", ""}} {
		t.Run("RUNS-442 "+c.name, func(t *testing.T) {
			// A new controller holds no lease.
			bp := queue.NewBackpressure(pool, queue.BackpressureConfig{DefaultMaxTokens: 1000, LocalLeaseSize: 10}, true)
			q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool, queue.WithBackpressureController(bp)),
				queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "runs442-" + newID()})
			require.NoError(t, q.PrepareRouteForJob(ctx, job))
			order.mu.Lock()
			order.sent = nil
			order.mu.Unlock()

			require.NoError(t, q.Enqueue(marked, acceptedRun(job, c.key)))

			order.mu.Lock()
			defer order.mu.Unlock()
			require.NotEmpty(t, order.sent)
			assert.Contains(t, order.sent[0], "INSERT INTO project_rate_limits")
			assert.NotContains(t, strings.Join(order.sent[1:], "\n"), "project_rate_limits", "the transaction does not touch the bucket row")
			if c.key == "" {
				assert.NotContains(t, order.sent, "begin", "with its token at hand the run is one statement")
			}
		})
	}
	var tokens int
	require.NoError(t, testDB.Pool.QueryRow(store.ProjectScopedContext(ctx, projectID),
		`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
	assert.Equal(t, 980, tokens, "two leases of ten")
}
