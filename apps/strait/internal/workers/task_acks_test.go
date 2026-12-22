package workers

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// fakeAckStore keeps the batches it is given. A task in locked fails the batch it is in, as a held row does.
type fakeAckStore struct {
	mu      sync.Mutex
	batches [][]store.WorkerAck
	locked  map[string]bool
	err     error
}

func (f *fakeAckStore) AcknowledgeWorkerTasks(_ context.Context, _ store.ProjectScope, acks []store.WorkerAck) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	for _, a := range acks {
		if f.locked[a.TaskID] {
			return store.ErrWorkerTaskLocked
		}
	}
	f.batches = append(f.batches, acks)
	return nil
}

func (f *fakeAckStore) stored() (ids []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, batch := range f.batches {
		for _, a := range batch {
			ids = append(ids, a.TaskID)
		}
	}
	return ids
}

const ackTestProject = "018f0000-0000-7000-8000-000000000001"

func newAckKey() ackKey {
	return ackKey{projectID: ackTestProject, workerID: "w", runID: uuid.NewString(), taskID: uuid.NewString()}
}

func TestTaskAcks(t *testing.T) {
	t.Parallel()

	t.Run("WRK-065 acknowledgements that arrive together share a write", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db := &fakeAckStore{}
			acks := newTaskAcks(db)
			ctx, stop := context.WithCancel(t.Context())
			loop := tasks.New(t)
			loop.Go(func() { acks.run(ctx) })
			for range 100 {
				acks.add(ctx, newAckKey(), time.Now())
			}
			time.Sleep(ackFlushInterval + time.Millisecond)
			synctest.Wait()
			assert.Len(t, db.batches, 1)
			assert.Len(t, db.stored(), 100)

			other := newAckKey()
			other.projectID = uuid.NewString()
			acks.add(ctx, other, time.Now())
			acks.add(ctx, newAckKey(), time.Now())
			time.Sleep(ackFlushInterval + time.Millisecond)
			synctest.Wait()
			assert.Len(t, db.batches, 3, "a write is of one project")

			last := newAckKey()
			acks.add(ctx, last, time.Now())
			stop()
			loop.Wait()
			assert.Contains(t, db.stored(), last.taskID, "the end of the loop writes what is left")
		})
	})

	t.Run("WRK-065 a result takes the acknowledgement along, and it is not written", func(t *testing.T) {
		t.Parallel()
		db := &fakeAckStore{}
		acks := newTaskAcks(db)
		key, at := newAckKey(), time.Now().Add(-time.Second)
		byRun := key
		byRun.taskID = ""
		for _, sent := range []ackKey{key, byRun} {
			acks.add(t.Context(), sent, at)
			assert.Equal(t, at, acks.take(t.Context(), key))
			assert.True(t, acks.take(t.Context(), key).IsZero(), "it is taken once")
		}
		require.True(t, acks.flush(t.Context()))
		assert.Empty(t, db.batches)
	})

	t.Run("WRK-065 one locked task keeps no other back", func(t *testing.T) {
		t.Parallel()
		held := newAckKey()
		db := &fakeAckStore{locked: map[string]bool{held.taskID: true}}
		acks := newTaskAcks(db)
		acks.add(t.Context(), held, time.Now())
		for range 20 {
			acks.add(t.Context(), newAckKey(), time.Now())
		}

		require.True(t, acks.flush(t.Context()))
		assert.Len(t, db.stored(), 20)
		db.locked = nil
		require.True(t, acks.flush(t.Context()))
		assert.Contains(t, db.stored(), held.taskID)
		assert.Empty(t, acks.pending)
	})

	t.Run("WRK-065 an outage loses no recent acknowledgement and fills no memory", func(t *testing.T) {
		t.Parallel()
		db := &fakeAckStore{err: errors.New("the database is away")}
		acks := newTaskAcks(db)
		acks.add(t.Context(), newAckKey(), time.Now().Add(-2*maxAckAge))
		recent := newAckKey()
		acks.add(t.Context(), recent, time.Now())
		assert.False(t, acks.flush(t.Context()))
		for range maxPendingAcks + 10 {
			acks.add(t.Context(), newAckKey(), time.Now())
		}
		assert.Len(t, acks.pending, maxPendingAcks)

		db.err = nil
		require.True(t, acks.flush(t.Context()))
		assert.Len(t, db.stored(), maxPendingAcks)
		assert.Contains(t, db.stored(), recent.taskID)
	})

	t.Run("WRK-065 an ack that names no task is dropped, and the others are noted for the stream's own worker and project", func(t *testing.T) {
		t.Parallel()
		svc := &workerService{acks: newTaskAcks(&fakeAckStore{})}
		run, task := uuid.NewString(), uuid.NewString()
		for _, bad := range []*workerv1.Acknowledged{nil, {}, {Id: "run-1"}, {Id: run, AssignmentId: "task-1"}} {
			svc.handleAck(t.Context(), "w", "p", bad)
		}
		assert.Empty(t, svc.acks.pending)

		svc.handleAck(t.Context(), "w", "p", &workerv1.Acknowledged{Id: run})
		svc.handleAck(t.Context(), "w", "p", &workerv1.Acknowledged{Id: run, AssignmentId: task})
		assert.Contains(t, svc.acks.pending, ackKey{projectID: "p", workerID: "w", runID: run})
		assert.Contains(t, svc.acks.pending, ackKey{projectID: "p", workerID: "w", runID: run, taskID: task})
	})
}
