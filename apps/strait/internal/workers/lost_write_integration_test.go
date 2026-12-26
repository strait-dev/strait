//go:build integration

package workers

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

var errConnectionReset = errors.New("connection reset")

// lossyPool commits the next statement that contains lose and drops its answer. With outage it answers
// nothing from then on, until away is false again.
type lossyPool struct {
	*pgxpool.Pool

	lose   string
	outage bool

	armed, away atomic.Bool
}

func (p *lossyPool) loses(sql string) bool {
	if !strings.Contains(sql, p.lose) || !p.armed.CompareAndSwap(true, false) {
		return false
	}
	p.away.Store(p.outage)
	return true
}

func (p *lossyPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if p.away.Load() {
		return nil, errConnectionReset
	}
	rows, err := p.Pool.Query(ctx, sql, args...)
	if err != nil || !p.loses(sql) {
		return rows, err
	}
	rows.Close()
	return nil, errors.Join(errConnectionReset, rows.Err())
}

func (p *lossyPool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if p.away.Load() {
		return pgconn.CommandTag{}, errConnectionReset
	}
	return p.Pool.Exec(ctx, sql, args...)
}

func (p *lossyPool) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if p.away.Load() {
		return unanswered{err: errConnectionReset}
	}
	for _, q := range b.QueuedQueries {
		if p.loses(q.SQL) {
			return unanswered{err: errors.Join(errConnectionReset, p.Pool.SendBatch(ctx, b).Close())}
		}
	}
	return p.Pool.SendBatch(ctx, b)
}

type unanswered struct {
	pgx.BatchResults

	err error
}

func (u unanswered) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, u.err }
func (u unanswered) Query() (pgx.Rows, error)         { return nil, u.err }
func (u unanswered) Close() error                     { return u.err }

// leaseLeft is how many seconds the database still gives the stream of a worker.
func (r *routing) leaseLeft(id string) (seconds float64) {
	r.t.Helper()
	require.NoError(r.t, r.env.DB.Pool.QueryRow(context.Background(),
		`SELECT extract(epoch FROM stream_lease_expires_at - now())::float8 FROM workers WHERE id = $1`, id).Scan(&seconds))
	return seconds
}

// useUpLease leaves the stream of a worker one second of its lease.
func (r *routing) useUpLease(id string) {
	r.t.Helper()
	_, err := r.env.DB.Pool.Exec(context.Background(),
		`UPDATE workers SET stream_lease_expires_at = now() + interval '1 second' WHERE id = $1`, id)
	require.NoError(r.t, err)
}

// A statement whose answer is lost may be stored. What the process does next holds for both.
func TestLostAnswers(t *testing.T) {
	t.Run("WRK-268 the lease is renewed after the write of a reconnect lost its answer", func(t *testing.T) {
		r := newDeliveryRouting(t)
		pool := &lossyPool{Pool: r.env.DB.Pool, lose: "INSERT INTO workers AS w"}
		r.q = store.New(pool)
		g := r.liveGateway("")
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		pool.armed.Store(true)
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		require.False(t, pool.armed.Load(), "the answer was lost")

		for range 2 {
			r.useUpLease("w1")
			beat := time.Now()
			g.server.registry.recordHeartbeat(r.projectID, "w1", beat)
			g.server.liveness.flush(context.Background(), beat)
			assert.Greater(t, r.leaseLeft("w1"), 15.0)
		}
	})

	t.Run("WRK-268 a row that a late write gave to an older stream is taken back", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		older := g.server.registry.Snapshot()[0]
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		g.server.liveness.restoreRow(context.Background(), older, time.Now())

		r.useUpLease("w1")
		beat := time.Now()
		g.server.registry.recordHeartbeat(r.projectID, "w1", beat)
		g.server.liveness.flush(context.Background(), beat)
		assert.Greater(t, r.leaseLeft("w1"), 15.0)
	})

	t.Run("WRK-270 a task left open by an outage does not take the run from its next worker", func(t *testing.T) {
		r := newDeliveryRouting(t)
		pool := &lossyPool{Pool: r.env.DB.Pool, lose: "INSERT INTO worker_tasks", outage: true}
		r.q = store.New(pool)
		g := r.liveGateway("")
		first := g.connect("a", workerOptions{slots: 1, work: neverAnswers})
		run := r.run()
		dispatcher := g.server.WorkerDispatcher(testTokenSigningKey)
		pool.armed.Store(true)
		require.ErrorIs(t, awaitOutcome(t, dispatched(t, within(t), dispatcher, run, r.job)).err, ErrCallNotSent)
		pool.away.Store(false)

		// The executor puts the run off on the same attempt, and another one claims it.
		ctx := context.Background()
		require.NoError(t, r.q.SnoozeRunWithLock(store.WithRunClaim(ctx, run.ID, run.ClaimGeneration), run.ID,
			domain.RunStateRunning, domain.RunStateWaiting, map[string]any{"next_retry_at": time.Now()}))
		require.NoError(t, r.q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		require.NoError(t, r.q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
			map[string]any{"started_at": time.Now()}))
		again, err := r.q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, run.Attempt, again.Attempt)
		second := g.connect("b", workerOptions{slots: 5, work: neverAnswers}) // With more free slots it is picked.
		dispatched(t, within(t), dispatcher, again, r.job)
		second.waitFor(1)

		first.leave()
		require.Eventually(t, func() bool { return r.workerRow("a").Status == "offline" }, 10*time.Second, 10*time.Millisecond)
		after, err := r.q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, after.Status, "the other worker runs the call")
		assert.Equal(t, run.Attempt, after.Attempt)
	})
}

// A worker may restart while the end of its old stream, or a drain it asked for, waits for a flush.
func TestRestartDuringFlush(t *testing.T) {
	restarted := func(t *testing.T, g *liveGateway, first *fakeWorker) {
		t.Helper()
		g.server.liveness.mu.Lock()
		defer g.server.liveness.mu.Unlock()
		first.leave()
		time.Sleep(100 * time.Millisecond) // The end of the stream has begun and waits.
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
	}

	t.Run("WRK-269 a call the new process does not have is given back", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		dispatcher := g.server.WorkerDispatcher(testTokenSigningKey)
		dispatcher.lostStreamGrace = 200 * time.Millisecond
		first := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		out := dispatched(t, within(t), dispatcher, r.run(), r.job)
		first.waitFor(1)
		restarted(t, g, first)
		require.ErrorIs(t, awaitOutcome(t, out).err, ErrWorkerTaskRequeued)
	})

	t.Run("WRK-271 the drain of the old stream does not stop the new one", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		g.server.registry.mu.RLock()
		old := g.server.registry.workers[workerRegistryKey(r.projectID, "w1")]
		g.server.registry.mu.RUnlock()
		svc := g.server.newWorkerService()
		svc.liveness, svc.audit = g.server.liveness, g.server.audit

		g.server.liveness.mu.Lock()
		done := later(t, func() { svc.drainStream(context.Background(), old, "bye") })
		time.Sleep(100 * time.Millisecond) // The drain is confirmed and its write waits.
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		g.server.liveness.mu.Unlock()
		done()
		assert.Equal(t, "active", r.workerRow("w1").Status)
	})
}
