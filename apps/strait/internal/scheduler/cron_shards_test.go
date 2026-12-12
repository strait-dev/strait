package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// shardFakeStore is a CronStore whose due schedules come from the test, one
// answer for each take of a shard.
type shardFakeStore struct {
	CronStore

	mu       sync.Mutex
	taken    []shardTake
	answer   func(shard, shards, call int) (store.DueSchedules, error)
	arrivals chan struct{}
	release  chan struct{}
	// waits names the shards that wait for release; nil means all of them.
	waits map[int]bool
	moved int
}

type shardTake struct{ shard, shards, limit int }

func (s *shardFakeStore) TakeDueSchedules(context.Context, store.SystemScope, int) (store.DueSchedules, error) {
	return store.DueSchedules{}, errors.New("an unsharded take")
}

func (s *shardFakeStore) TakeDueScheduleShard(ctx context.Context, _ store.SystemScope, limit, shard, shards int) (store.DueSchedules, error) {
	s.mu.Lock()
	s.taken = append(s.taken, shardTake{shard: shard, shards: shards, limit: limit})
	call := 0
	for _, t := range s.taken {
		if t.shard == shard {
			call++
		}
	}
	s.mu.Unlock()
	if s.arrivals != nil && call == 1 && (s.waits == nil || s.waits[shard]) {
		s.arrivals <- struct{}{}
		select {
		case <-s.release:
		case <-ctx.Done():
			return store.DueSchedules{}, ctx.Err()
		}
	}
	return s.answer(shard, shards, call)
}

func (s *shardFakeStore) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	return fn(ctx, nil)
}

func (s *shardFakeStore) MoveSchedules(_ context.Context, moves []store.ScheduleMove) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.moved += len(moves)
	return nil
}

// dueJobs is n schedules of jobs that cannot fire, so that a take costs a move.
func dueJobs(n int) store.DueSchedules {
	due := store.DueSchedules{Now: time.Now()}
	for i := range n {
		due.Schedules = append(due.Schedules, store.Schedule{
			Key:        store.ScheduleKey{Kind: store.ScheduleKindJob, TargetID: string(rune('a' + i))},
			NextFireAt: due.Now.Add(-time.Second),
		})
	}
	return due
}

func TestTRIG025_ShardWorkersRunTogetherAndEachTakesItsOwnShard(t *testing.T) {
	t.Parallel()

	fake := &shardFakeStore{
		arrivals: make(chan struct{}, 3),
		release:  make(chan struct{}),
		answer:   func(int, int, int) (store.DueSchedules, error) { return store.DueSchedules{}, nil },
	}
	cs := NewCronScheduler(fake, &mockQueue{}, nil).WithFireWorkers(3)

	done := make(chan error, 1)
	go func() {
		_, err := cs.fireDueShards(context.Background(), time.Now().Add(time.Minute))
		done <- err
	}()

	// Every worker is inside its take before any is let go: they are concurrent.
	for range 3 {
		select {
		case <-fake.arrivals:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the workers did not run together")
		}
	}
	close(fake.release)
	require.NoError(t, <-done)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	shards := map[int]int{}
	for _, take := range fake.taken {
		assert.Equal(t, 3, take.shards)
		assert.Equal(t, cronBatchSize, take.limit)
		shards[take.shard]++
	}
	assert.Equal(t, map[int]int{0: 1, 1: 1, 2: 1}, shards, "each shard is taken once when nothing is due")
}

func TestTRIG025_ShardWorkerDrainsItsShardUntilABatchComesBackShort(t *testing.T) {
	t.Parallel()

	fake := &shardFakeStore{answer: func(shard, _, call int) (store.DueSchedules, error) {
		// Shard 1 has two full batches and a short one; the others have nothing.
		switch {
		case shard == 1 && call < 3:
			return dueJobs(2), nil
		case shard == 1:
			return dueJobs(1), nil
		}
		return store.DueSchedules{}, nil
	}}
	cs := NewCronScheduler(fake, &mockQueue{}, nil).WithFireWorkers(3)
	cs.batchSize = 2

	behind, err := cs.fireDueShards(context.Background(), time.Now().Add(time.Minute))

	require.NoError(t, err)
	assert.False(t, behind, "every shard ended on a short batch")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	calls := map[int]int{}
	for _, take := range fake.taken {
		calls[take.shard]++
	}
	assert.Equal(t, map[int]int{0: 1, 1: 3, 2: 1}, calls)
	assert.Equal(t, 5, fake.moved, "the schedules of the three batches were moved")
}

func TestTRIG025_ShardWorkerStopsAtTheEndOfTheTermAndSaysItIsBehind(t *testing.T) {
	t.Parallel()

	fake := &shardFakeStore{answer: func(shard, _, _ int) (store.DueSchedules, error) {
		if shard == 0 {
			return dueJobs(2), nil
		}
		return store.DueSchedules{}, nil
	}}
	cs := NewCronScheduler(fake, &mockQueue{}, nil).WithFireWorkers(2)
	cs.batchSize = 2

	behind, err := cs.fireDueShards(context.Background(), time.Now().Add(-time.Second))

	require.NoError(t, err)
	assert.True(t, behind, "the term was over while a shard still had a full batch")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.Len(t, fake.taken, 2, "each shard was taken once and none again after the term")
}

func TestTRIG025_ShardWorkerFailureStopsTheOthersAndIsReturned(t *testing.T) {
	t.Parallel()

	boom := errors.New("take failed")
	fake := &shardFakeStore{
		arrivals: make(chan struct{}, 3),
		release:  make(chan struct{}),
		// Shards 0 and 2 wait for a release that never comes; shard 1 fails at once.
		waits: map[int]bool{0: true, 2: true},
		answer: func(shard, _, _ int) (store.DueSchedules, error) {
			if shard == 1 {
				return store.DueSchedules{}, boom
			}
			return store.DueSchedules{}, nil
		},
	}
	cs := NewCronScheduler(fake, &mockQueue{}, nil).WithFireWorkers(3)

	done := make(chan error, 1)
	go func() {
		_, err := cs.fireDueShards(context.Background(), time.Now().Add(time.Minute))
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, boom)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "a failed worker left the others running")
	}
}

func TestTRIG025_FireWorkersDefaultToOne(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 1, NewCronScheduler(&shardFakeStore{}, &mockQueue{}, nil).workers(), "no workers set means one")
	assert.Equal(t, 8, NewCronScheduler(&shardFakeStore{}, &mockQueue{}, nil).WithFireWorkers(8).workers())
}

// claimFakeStore answers what a workflow fire asks: every claim is free and
// nothing runs yet.
type claimFakeStore struct{ *shardFakeStore }

func (claimFakeStore) TryAcquireCronFire(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}

func (claimFakeStore) KeepCronFire(context.Context, string, string, time.Duration) error { return nil }

func (claimFakeStore) CronWorkflowRunExists(context.Context, string, string, string) (bool, error) {
	return false, nil
}

// dueWorkflows is n schedules of workflows that fire.
func dueWorkflows(shard, n int) store.DueSchedules {
	due := store.DueSchedules{Now: time.Now()}
	for i := range n {
		id := fmt.Sprintf("wf-%d-%d", shard, i)
		due.Schedules = append(due.Schedules, store.Schedule{
			Key: store.ScheduleKey{Kind: store.ScheduleKindWorkflow, TargetID: id}, ProjectID: "p",
			NextFireAt: due.Now.Add(-time.Second),
			Workflow:   &domain.Workflow{ID: id, ProjectID: "p", Cron: "* * * * *", Enabled: true},
		})
	}
	return due
}

// The fire workers are clamped to what the background pool can spare, and a
// workflow start takes a connection as a fire transaction does.
func TestWorkflowStartsStayInsideTheFireWorkers_TRIG122(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const workers, each = 3, 20
		var starting, started atomic.Int64
		var tooMany atomic.Bool
		trigger := &mockWorkflowTrigger{triggerWorkflowFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.WorkflowRun, error) {
			if starting.Add(1) > workers {
				tooMany.Store(true)
			}
			time.Sleep(50 * time.Millisecond)
			starting.Add(-1)
			started.Add(1)
			return &domain.WorkflowRun{}, nil
		}}
		fake := &shardFakeStore{answer: func(shard, _, call int) (store.DueSchedules, error) {
			if call > 1 {
				return store.DueSchedules{}, nil
			}
			return dueWorkflows(shard, each), nil
		}}
		cs := NewCronScheduler(claimFakeStore{fake}, &mockQueue{}, trigger).WithFireWorkers(workers)

		_, err := cs.fireDueShards(t.Context(), time.Now().Add(time.Minute))

		require.NoError(t, err)
		assert.EqualValues(t, workers*each, started.Load(), "every workflow started")
		assert.False(t, tooMany.Load(), "more workflows started at once than there are fire workers")
	})
}
