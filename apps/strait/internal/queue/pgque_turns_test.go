package queue

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func turnEvent(run, project string, priority int, createdAt int64) pgQueCandidate {
	return pgQueCandidate{
		Event: pgQueReadyEvent{RunID: run, Generation: 1}, priority: priority, createdAt: createdAt, projectID: project,
	}
}

func eventRuns(candidates []pgQueCandidate) []string {
	runs := make([]string, len(candidates))
	for i := range candidates {
		runs[i] = candidates[i].Event.RunID
	}
	return runs
}

func TestTakeTurns(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-449 the projects of a batch take turns and each keeps its run order", func(t *testing.T) {
		t.Parallel()
		events := []pgQueCandidate{
			turnEvent("noisy-old", "noisy", 5, 1), turnEvent("noisy-new", "noisy", 5, 3), turnEvent("noisy-first", "noisy", 9, 2),
			turnEvent("quiet-high", "quiet", 1, 8), turnEvent("quiet-low", "quiet", 0, 4),
		}
		takeTurns(events, 0)
		assert.Equal(t, []string{"noisy-first", "quiet-high", "noisy-old", "quiet-low", "noisy-new"}, eventRuns(events))
	})

	t.Run("RUNS-449 one project alone is claimed in run order, from the turn the batch is at", func(t *testing.T) {
		t.Parallel()
		events := []pgQueCandidate{turnEvent("b", "p", 0, 2), turnEvent("c", "p", 0, 3), turnEvent("a", "p", 0, 1)}
		takeTurns(events, 7)
		assert.Equal(t, []string{"a", "b", "c"}, eventRuns(events))
		assert.Equal(t, []int32{7, 8, 9}, []int32{events[0].turn, events[1].turn, events[2].turn})
	})
}

// backlogBatch is a batch of n runs of one project in claim order.
func backlogBatch(n int) *pgQueActiveBatch {
	batch := &pgQueActiveBatch{BatchID: 1, orderedAt: time.Now()}
	for i := range n {
		event := turnEvent("noisy", "noisy", 0, int64(i+1))
		event.Message.ID = int64(i + 1)
		batch.Ready = append(batch.Ready, event)
	}
	takeTurns(batch.Ready, 0)
	return batch
}

func earlyEvents(project string, runs ...string) []pgQueCandidate {
	found := make([]pgQueCandidate, len(runs))
	for i, run := range runs {
		found[i] = turnEvent(run, project, 0, int64(1000+i))
		found[i].early = true
	}
	return found
}

func TestPgQueActiveBatchEarlyRuns(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-450 runs found ahead of their events take a turn at once", func(t *testing.T) {
		t.Parallel()
		batch := backlogBatch(20)
		batch.take(&pgQueSliceRequest{Size: 10})
		batch.addEarly(earlyEvents("quiet", "quiet-1", "quiet-2"))
		batch.addEarly(earlyEvents("other", "other-1"))
		assert.Equal(t, []string{"other-1", "quiet-1", "noisy", "quiet-2", "noisy"},
			eventRuns(batch.take(&pgQueSliceRequest{Size: 5})))
		assert.Equal(t, int32(11), batch.turn)
	})

	t.Run("RUNS-450 a project the batch comes to within two turns is in reach", func(t *testing.T) {
		t.Parallel()
		batch := backlogBatch(5)
		batch.addEarly(earlyEvents("quiet", "quiet-1"))
		assert.ElementsMatch(t, []string{"noisy", "quiet"}, batch.projectsInReach())
		batch.take(&pgQueSliceRequest{Size: 2})
		assert.Equal(t, []string{"noisy"}, batch.projectsInReach(), "its runs were all taken, so it is looked up again")
	})

	t.Run("RUNS-451 runs found ahead go back to their place and never to PgQue", func(t *testing.T) {
		t.Parallel()
		batch := backlogBatch(3)
		batch.addEarly(earlyEvents("quiet", "quiet-1"))
		first := batch.take(&pgQueSliceRequest{Size: 2})
		batch.putBack(first)
		assert.Equal(t, []string{"noisy", "noisy", "noisy"}, eventRuns(batch.Ready))
		assert.Equal(t, []string{"quiet-1"}, eventRuns(batch.Early))
		assert.Equal(t, []int64{1}, messageIDs(withoutEarly(first)))
	})

	t.Run("RUNS-451 runs found ahead do not keep the batch open", func(t *testing.T) {
		t.Parallel()
		batch := backlogBatch(1)
		batch.take(&pgQueSliceRequest{Size: 1})
		batch.addEarly(earlyEvents("quiet", "quiet-1"))
		assert.True(t, batch.empty())
	})

	t.Run("RUNS-451 a claim that cannot start a run found ahead does not hold it as an event of the batch", func(t *testing.T) {
		t.Parallel()
		for name, claimed := range map[string][]domain.JobRun{
			"beside a claimed run": {{ID: "noisy", ClaimGeneration: 1}},
			"alone":                nil,
		} {
			db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
				return claimed, []pgQueGenerationRow{{runID: "quiet-1", generation: 1}}, nil
			}}
			q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
			state := newPgQueRouteState("stq_early")
			batch := backlogBatch(3)
			state.activeBatch = batch
			batch.addEarly(earlyEvents("quiet", "quiet-1"))
			request := pgQueSliceRequest{Size: 2}
			reservation, _ := takeSlice(state, request)
			require.Equal(t, []string{"noisy", "quiet-1"}, eventRuns(reservation.Candidates), name)
			_, err := q.claimReservation(t.Context(), state, reservation, 2, &request, pgQueClaimFilter{})
			require.NoError(t, err, name)
			assert.Empty(t, batch.Passed, name)
			assert.Equal(t, []int64{2, 3}, messageIDs(batch.Ready), name)
		}
	})
}

// lookDB answers the look ahead with found, and fails it when found is nil.
type lookDB struct {
	mockDBTX

	found   func(projects []string) []pgQueCandidate
	looks   atomic.Int64
	started chan struct{}
	release chan struct{}
}

func (db *lookDB) SendBatch(_ context.Context, batch *pgx.Batch) pgx.BatchResults {
	db.looks.Add(1)
	if db.started != nil {
		db.started <- struct{}{}
		<-db.release
	}
	results := &lookResults{}
	if db.found == nil {
		results.err = assert.AnError
		return results
	}
	results.rows.found = db.found(batch.QueuedQueries[1].Arguments[0].([]string))
	return results
}

type lookResults struct {
	pgx.BatchResults

	rows lookRows
	err  error
}

func (r *lookResults) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, r.err }
func (r *lookResults) Query() (pgx.Rows, error)         { return &r.rows, nil }
func (r *lookResults) Close() error                     { return nil }

type lookRows struct {
	noRows

	found []pgQueCandidate
	next  int
}

func (r *lookRows) Next() bool {
	r.next++
	return r.next <= len(r.found)
}

func (r *lookRows) Scan(dest ...any) error {
	found := &r.found[r.next-1]
	*dest[0].(*string) = found.Event.RunID
	*dest[1].(*int64) = found.Event.Generation
	*dest[2].(*int) = found.priority
	*dest[3].(*time.Time) = time.UnixMicro(found.createdAt)
	*dest[4].(*string) = found.projectID
	return nil
}

func TestPgQueLookAhead(t *testing.T) {
	t.Parallel()

	newRoute := func(db *lookDB, n int) (*PgQueQueue, *pgQueRouteState) {
		state := newPgQueRouteState("stq_look")
		state.manyProjects = true
		state.activeBatch = backlogBatch(n)
		return NewPgQueQueue(db, nil, PgQueConfig{}), state
	}
	claim := func(t *testing.T, q *PgQueQueue, state *pgQueRouteState, request pgQueSliceRequest) []string {
		t.Helper()
		reservation, err := q.reserveFromActiveBatch(t.Context(), state, state.queueName, request)
		require.NoError(t, err)
		return eventRuns(reservation.Candidates)
	}

	t.Run("RUNS-450 a claim looks for the projects the batch has nothing of", func(t *testing.T) {
		t.Parallel()
		db := &lookDB{found: func(projects []string) []pgQueCandidate {
			assert.Equal(t, []string{"noisy"}, projects)
			return earlyEvents("quiet", "quiet-1")
		}}
		q, state := newRoute(db, 10)
		assert.Equal(t, []string{"noisy", "quiet-1", "noisy"}, claim(t, q, state, pgQueSliceRequest{Size: 3}))
		assert.EqualValues(t, 1, db.looks.Load())
	})

	t.Run("RUNS-452 only a claim that leaves events behind on a route of many projects looks", func(t *testing.T) {
		t.Parallel()
		for name, tc := range map[string]struct {
			request pgQueSliceRequest
			change  func(*pgQueRouteState)
		}{
			"takes the rest of the batch": {request: pgQueSliceRequest{Size: 10}},
			"has runs already":            {request: pgQueSliceRequest{Size: 1, Holding: true}},
			"is for one project":          {request: pgQueSliceRequest{Size: 1, ProjectID: "noisy"}},
			"on the route of a worker queue": {
				request: pgQueSliceRequest{Size: 1}, change: func(s *pgQueRouteState) { s.manyProjects = false },
			},
			"while another looks": {
				request: pgQueSliceRequest{Size: 1}, change: func(s *pgQueRouteState) { s.looking = true },
			},
			"too soon after the last look": {
				request: pgQueSliceRequest{Size: 1}, change: func(s *pgQueRouteState) { s.nextLook = time.Now().Add(time.Hour) },
			},
		} {
			db := &lookDB{}
			q, state := newRoute(db, 10)
			if tc.change != nil {
				tc.change(state)
			}
			assert.Len(t, claim(t, q, state, tc.request), tc.request.Size, name)
			assert.Zero(t, db.looks.Load(), name)
		}
	})

	t.Run("RUNS-452 looks that find nothing come further apart, and one that finds a run brings them back", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			found := []pgQueCandidate{}
			db := &lookDB{found: func([]string) []pgQueCandidate { return found }}
			q, state := newRoute(db, 100)
			for _, gap := range []time.Duration{2 * pgQueLookGap, 4 * pgQueLookGap, pgQueLookIdleGap} {
				claim(t, q, state, pgQueSliceRequest{Size: 1})
				assert.Equal(t, gap, time.Until(state.nextLook))
				time.Sleep(gap)
			}
			found = earlyEvents("quiet", "quiet-1")
			claim(t, q, state, pgQueSliceRequest{Size: 1})
			assert.Equal(t, pgQueLookGap, time.Until(state.nextLook))
		})
	})

	t.Run("RUNS-452 other claims go on during a slow look, which makes the next one rarer", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db := &lookDB{
				found:   func([]string) []pgQueCandidate { return earlyEvents("quiet", "quiet-1") },
				started: make(chan struct{}), release: make(chan struct{}),
			}
			q, state := newRoute(db, 10)
			slow := make(chan []string, 1)
			go func() { slow <- claim(t, q, state, pgQueSliceRequest{Size: 2}) }()
			<-db.started
			assert.Equal(t, []string{"noisy"}, claim(t, q, state, pgQueSliceRequest{Size: 1}))
			time.Sleep(time.Second)
			db.release <- struct{}{}
			assert.Contains(t, <-slow, "quiet-1")
			assert.Equal(t, pgQueLookRest*time.Second, time.Until(state.nextLook))
		})
	})

	t.Run("RUNS-452 runs found after the batch ended are dropped", func(t *testing.T) {
		t.Parallel()
		db := &lookDB{found: func([]string) []pgQueCandidate { return earlyEvents("quiet", "quiet-1") }}
		q, state := newRoute(db, 10)
		old := state.activeBatch
		state.activeBatch = backlogBatch(3)
		q.lookAhead(t.Context(), state, old, nil)
		assert.Empty(t, old.Early)
		assert.Empty(t, state.activeBatch.Early)
	})

	t.Run("RUNS-452 a look that fails leaves the claim with the batch", func(t *testing.T) {
		t.Parallel()
		q, state := newRoute(&lookDB{}, 10)
		assert.Len(t, claim(t, q, state, pgQueSliceRequest{Size: 3}), 3)
		assert.False(t, state.looking)

		q = NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
		state.nextLook = time.Time{}
		assert.Len(t, claim(t, q, state, pgQueSliceRequest{Size: 3}), 3, "nor does a handle that sends no batches")
	})
}
