package queue

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// idleRouteDB answers a route with no events and counts its forced ticks.
func idleRouteDB(ticks *atomic.Int64) *mockDBTX {
	return &mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) { return &noRows{}, nil },
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				*dest[0].(*int64) = 0
				return nil
			}}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "queue_force_tick") {
				ticks.Add(1)
			}
			return pgconn.CommandTag{}, nil
		},
	}
}

func TestPgQueReceiveWaitsForTheTickGapWithoutTheRouteLock(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-377 the route lock is free while a claim waits for the tick gap", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var ticks atomic.Int64
			q := NewPgQueQueue(idleRouteDB(&ticks), nil, PgQueConfig{ForcedTickGap: time.Second})
			state := newPgQueRouteState("stq_gap")
			state.lastForceTick = time.Now()
			began := time.Now()
			go func() {
				_, err := q.reserveFromActiveBatch(t.Context(), state, "stq_gap", pgQueSliceRequest{Size: 1, Since: time.Now()})
				assert.NoError(t, err)
			}()
			synctest.Wait()

			require.True(t, state.mu.TryLock(), "the claim waits without state.mu")
			state.mu.Unlock()
			assert.Zero(t, ticks.Load())

			state.receiving <- struct{}{}
			assert.EqualValues(t, 1, ticks.Load(), "the wait ends in a tick, so the event of the wake is visible")
			assert.Equal(t, time.Second, time.Since(began))
		})
	})

	t.Run("RUNS-377 claims that arrive during the wait share its tick", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var ticks atomic.Int64
			q := NewPgQueQueue(idleRouteDB(&ticks), nil, PgQueConfig{ForcedTickGap: time.Second})
			state := newPgQueRouteState("stq_gap")
			state.lastForceTick = time.Now()
			for range 4 {
				go func() {
					reservation, err := q.reserveFromActiveBatch(t.Context(), state, "stq_share", pgQueSliceRequest{Size: 1, Since: time.Now()})
					assert.NoError(t, err)
					assert.Nil(t, reservation.Batch)
				}()
				time.Sleep(time.Millisecond)
			}
			time.Sleep(time.Minute)
			synctest.Wait()
			assert.EqualValues(t, 1, ticks.Load())

			_, err := q.reserveFromActiveBatch(t.Context(), state, "stq_share", pgQueSliceRequest{Size: 1, Since: time.Now()})
			require.NoError(t, err)
			assert.EqualValues(t, 2, ticks.Load(), "a claim that comes after the tick makes its own")
		})
	})

	t.Run("RUNS-379 a claim that has runs returns them without waiting for a tick", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var ticks atomic.Int64
			q := NewPgQueQueue(idleRouteDB(&ticks), nil, PgQueConfig{ForcedTickGap: time.Second})
			state := newPgQueRouteState("stq_holding")
			state.lastForceTick = time.Now()
			began := time.Now()
			reservation, err := q.reserveFromActiveBatch(t.Context(), state, "stq_holding",
				pgQueSliceRequest{Size: 1, Holding: true, Since: time.Now()})
			require.NoError(t, err)
			assert.Nil(t, reservation.Batch)
			assert.Zero(t, time.Since(began))
			assert.Zero(t, ticks.Load())
		})
	})
}

func TestPgQueReserveWaitsForTheLastSlicesOfABatch(t *testing.T) {
	t.Parallel()

	ready := func(id int64) pgQueCandidate {
		return pgQueCandidate{Message: pgQueMessage{ID: id}, Event: pgQueReadyEvent{RunID: "run"}}
	}

	t.Run("RUNS-378 a claim waits for the slices out and then takes what came back", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var ticks atomic.Int64
			q := NewPgQueQueue(idleRouteDB(&ticks), nil, PgQueConfig{})
			batch := &pgQueActiveBatch{InFlight: 1}
			state := newPgQueRouteState("stq_wait")
			state.activeBatch = batch
			got := make(chan pgQueBatchReservation, 1)
			go func() {
				reservation, err := q.reserveFromActiveBatch(t.Context(), state, "stq_wait", pgQueSliceRequest{Size: 1, Since: time.Now()})
				assert.NoError(t, err)
				got <- reservation
			}()
			synctest.Wait()
			require.Empty(t, got)

			require.NoError(t, q.finishBatchReservation(t.Context(), state, batch, pgQueLeftovers{Ready: []pgQueCandidate{ready(7)}}))
			assert.Equal(t, []int64{7}, messageIDs((<-got).Candidates))
			assert.Zero(t, ticks.Load())
		})
	})

	t.Run("RUNS-378 the end of the batch lets the claim receive the next one", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var ticks atomic.Int64
			q := NewPgQueQueue(idleRouteDB(&ticks), nil, PgQueConfig{})
			batch := &pgQueActiveBatch{InFlight: 1}
			state := newPgQueRouteState("stq_next")
			state.activeBatch = batch
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, err := q.reserveFromActiveBatch(t.Context(), state, "stq_next", pgQueSliceRequest{Size: 1, Since: time.Now()})
				assert.NoError(t, err)
			}()
			synctest.Wait()
			require.NoError(t, q.finishBatchReservation(t.Context(), state, batch, pgQueLeftovers{}))
			<-done
			assert.EqualValues(t, 1, ticks.Load())
		})
	})

	t.Run("RUNS-378 a stuck slice holds a claim for a bounded time, and one with runs not at all", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
			state := newPgQueRouteState("stq_stuck")
			state.activeBatch = &pgQueActiveBatch{InFlight: 1}
			for _, tc := range []struct {
				holding bool
				want    time.Duration
			}{{holding: true}, {holding: false, want: pgQueSliceWait}} {
				began := time.Now()
				reservation, err := q.reserveFromActiveBatch(t.Context(), state, "stq_stuck", pgQueSliceRequest{Size: 1, Holding: tc.holding})
				require.NoError(t, err)
				assert.Nil(t, reservation.Batch)
				assert.Equal(t, tc.want, time.Since(began))
			}
		})
	})
}

// batchOrderRows answers the read of a batch's claim order: a priority for each run, and no
// row for a run that is no longer queued.
type batchOrderRows struct {
	noRows

	runIDs     []string
	priorities map[string]int
	next       int
}

func (r *batchOrderRows) Next() bool {
	for r.next++; r.next <= len(r.runIDs); r.next++ {
		if _, queued := r.priorities[r.runIDs[r.next-1]]; queued {
			return true
		}
	}
	return false
}

func (r *batchOrderRows) Scan(dest ...any) error {
	*dest[0].(*int64) = int64(r.next)
	*dest[1].(*int) = r.priorities[r.runIDs[r.next-1]]
	*dest[2].(*time.Time) = time.Unix(1, 0)
	*dest[3].(*string) = "project"
	return nil
}

func TestPgQueClaimsAndTheReadOfTheOrder(t *testing.T) {
	t.Parallel()

	event := func(id int64, run string) pgQueCandidate {
		return pgQueCandidate{Message: pgQueMessage{ID: id}, Event: pgQueReadyEvent{RunID: run}}
	}
	// orderDB holds the read of the order until release is closed, and fails the test when
	// any call is made under the route lock.
	orderDB := func(t *testing.T, state *pgQueRouteState, release <-chan struct{}, priorities map[string]int) *mockDBTX {
		t.Helper()
		var ticks atomic.Int64
		db := idleRouteDB(&ticks)
		query, queryRow, exec := db.queryFn, db.queryRowFn, db.execFn
		unlocked := func() {
			if assert.True(t, state.mu.TryLock(), "no database call holds state.mu") {
				state.mu.Unlock()
			}
		}
		db.queryFn = func(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
			unlocked()
			if strings.Contains(sql, "WITH ORDINALITY") {
				<-release
				return &batchOrderRows{runIDs: args[0].([]string), priorities: priorities}, nil
			}
			return query(ctx, sql, args...)
		}
		db.queryRowFn = func(ctx context.Context, sql string, args ...any) pgx.Row {
			unlocked()
			return queryRow(ctx, sql, args...)
		}
		db.execFn = func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			unlocked()
			return exec(ctx, sql, args...)
		}
		return db
	}
	claim := func(t *testing.T, q *PgQueQueue, state *pgQueRouteState) <-chan []int64 {
		t.Helper()
		got := make(chan []int64, 1)
		go func() {
			reservation, err := q.reserveFromActiveBatch(t.Context(), state, state.queueName, pgQueSliceRequest{Size: 1, Since: time.Now()})
			assert.NoError(t, err)
			got <- messageIDs(reservation.Candidates)
		}()
		return got
	}

	t.Run("RUNS-380 claims wait for the first order of a batch with the route lock free", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			state := newPgQueRouteState("stq_order")
			state.activeBatch = &pgQueActiveBatch{Ready: []pgQueCandidate{event(1, "low"), event(2, "gone"), event(3, "high"), event(4, "mid")}}
			q := NewPgQueQueue(orderDB(t, state, release, map[string]int{"low": 1, "high": 9, "mid": 5}), nil, PgQueConfig{})
			first := claim(t, q, state)
			synctest.Wait()
			second := claim(t, q, state)
			// Longer than a claim waits for slices: what it waits for here is events it can have.
			time.Sleep(2 * pgQueSliceWait)
			synctest.Wait()
			require.Empty(t, first)
			require.Empty(t, second)

			close(release)
			assert.ElementsMatch(t, []int64{3, 4}, append(<-first, <-second...))
			assert.Equal(t, []int64{1}, messageIDs(state.activeBatch.Ready), "the event of a run no longer queued is gone")
		})
	})

	t.Run("RUNS-380 a claim does not wait while the order is read again", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			state := newPgQueRouteState("stq_reorder")
			batch := &pgQueActiveBatch{
				Ready:     []pgQueCandidate{event(1, "a"), event(2, "b"), event(3, "c")},
				orderedAt: time.Now(),
			}
			for i := range batch.Ready {
				batch.Ready[i].createdAt = 1
			}
			state.activeBatch = batch
			q := NewPgQueQueue(orderDB(t, state, release, map[string]int{"a": 1, "b": 1, "c": 9}), nil, PgQueConfig{})
			time.Sleep(pgQueBatchOrderAge)
			reader := claim(t, q, state)
			synctest.Wait()
			require.Empty(t, reader)

			assert.Equal(t, []int64{1}, <-claim(t, q, state), "the old order stands")
			close(release)
			assert.Equal(t, []int64{3}, <-reader, "the new one counts from here")
			assert.Equal(t, []int64{2}, messageIDs(batch.Ready), "and does not bring back an event that was taken")
		})
	})

	t.Run("RUNS-380 a read that fails leaves the order to the next claim", func(t *testing.T) {
		t.Parallel()
		state := newPgQueRouteState("stq_order_error")
		state.activeBatch = &pgQueActiveBatch{Ready: []pgQueCandidate{event(1, "a"), event(2, "b")}}
		release := make(chan struct{})
		close(release)
		db := orderDB(t, state, release, map[string]int{"a": 1, "b": 2})
		query := db.queryFn
		db.queryFn = func(context.Context, string, ...any) (pgx.Rows, error) { return nil, assert.AnError }
		q := NewPgQueQueue(db, nil, PgQueConfig{})
		_, err := q.reserveFromActiveBatch(t.Context(), state, state.queueName, pgQueSliceRequest{Size: 1})
		require.ErrorIs(t, err, assert.AnError)

		db.queryFn = query
		assert.Equal(t, []int64{2}, <-claim(t, q, state))
	})

	t.Run("RUNS-380 the receive and the ack leave the route lock free", func(t *testing.T) {
		t.Parallel()
		state := newPgQueRouteState("stq_unlocked")
		q := NewPgQueQueue(orderDB(t, state, nil, nil), nil, PgQueConfig{})
		assert.Empty(t, <-claim(t, q, state))

		batch := &pgQueActiveBatch{InFlight: 1}
		state.activeBatch = batch
		require.NoError(t, q.finishBatchReservation(t.Context(), state, batch, pgQueLeftovers{}))
		assert.Nil(t, state.activeBatch)
	})
}

func TestPgQueActiveBatchTake(t *testing.T) {
	t.Parallel()

	candidate := func(id int64, priority int, project string) pgQueCandidate {
		return pgQueCandidate{Message: pgQueMessage{ID: id}, priority: priority, createdAt: 1, projectID: project}
	}
	ordered := func() *pgQueActiveBatch {
		return &pgQueActiveBatch{
			Ready: []pgQueCandidate{
				candidate(1, 9, "a"), candidate(2, 8, "b"), candidate(3, 7, "a"), candidate(4, 6, "a"),
			},
			Passed:    []pgQueCandidate{candidate(5, 10, "a")},
			orderedAt: time.Now(),
		}
	}

	t.Run("a slice is the front of the batch", func(t *testing.T) {
		t.Parallel()
		batch := ordered()
		assert.Equal(t, []int64{1, 2}, messageIDs(batch.take(&pgQueSliceRequest{Size: 2})))
		assert.Equal(t, []int64{3, 4}, messageIDs(batch.take(&pgQueSliceRequest{Size: 9})))
		assert.Equal(t, []int64{5}, messageIDs(batch.take(&pgQueSliceRequest{Size: 9})), "passed events come after the others")
		assert.True(t, batch.empty())
	})

	t.Run("a project slice skips the others", func(t *testing.T) {
		t.Parallel()
		batch := ordered()
		assert.Equal(t, []int64{1, 3}, messageIDs(batch.take(&pgQueSliceRequest{Size: 2, ProjectID: "a"})))
		assert.Equal(t, []int64{2, 4}, messageIDs(batch.Ready))
		assert.Equal(t, []int64{2, 4, 5}, messageIDs(batch.take(&pgQueSliceRequest{Size: 1, ProjectID: "c"})),
			"a project with no event in the batch takes all of it, so later batches can be read")
	})

	t.Run("RUNS-382 a partition leaves the events of the others and takes those nobody here claims", func(t *testing.T) {
		t.Parallel()
		batch := ordered()
		partitions := []string{"A", "b", "c"}
		assert.Equal(t, []int64{1, 3}, messageIDs(batch.take(&pgQueSliceRequest{Size: 2, ProjectID: "a", Partitions: partitions})))
		assert.Empty(t, batch.take(&pgQueSliceRequest{Size: 1, ProjectID: "c", Partitions: partitions}))
		assert.Equal(t, []int64{2, 4, 5}, messageIDs(batch.Ready))
		batch.putBack([]pgQueCandidate{candidate(6, 1, "d")})
		assert.Equal(t, []int64{6}, messageIDs(batch.take(&pgQueSliceRequest{Size: 1, ProjectID: "c", Partitions: partitions})))
	})

	t.Run("events put back keep the claim order and do not touch another slice", func(t *testing.T) {
		t.Parallel()
		batch := ordered()
		first, second := batch.take(&pgQueSliceRequest{Size: 1}), batch.take(&pgQueSliceRequest{Size: 2})
		batch.putBack(second)
		batch.putBack(first)
		assert.Equal(t, []int64{1, 2, 3, 4}, messageIDs(batch.Ready))
		assert.Equal(t, []int64{1}, messageIDs(first))
	})

	t.Run("an event put back without a place in the order has the order read again", func(t *testing.T) {
		t.Parallel()
		batch := ordered()
		batch.putBack([]pgQueCandidate{{Message: pgQueMessage{ID: 9}}})
		assert.True(t, batch.orderedAt.IsZero())
	})
}
