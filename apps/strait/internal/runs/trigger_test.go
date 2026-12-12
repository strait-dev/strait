package runs_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

type fakeQueue struct {
	err      error
	enqueued []*domain.JobRun
	inTx     int
}

func (q *fakeQueue) Enqueue(_ context.Context, run *domain.JobRun) error {
	if q.err != nil {
		return q.err
	}
	q.enqueued = append(q.enqueued, run)
	return nil
}

func (q *fakeQueue) EnqueueInTx(ctx context.Context, _ store.DBTX, run *domain.JobRun) error {
	q.inTx++
	return q.Enqueue(ctx, run)
}

type fakeStore struct {
	byKey   map[string]*domain.JobRun
	created []*domain.JobRun
}

func (s *fakeStore) GetRunByIdempotencyKey(_ context.Context, jobID, key string) (*domain.JobRun, error) {
	return s.byKey[jobID+"/"+key], nil
}

func (s *fakeStore) CreateRun(_ context.Context, run *domain.JobRun) error {
	s.created = append(s.created, run)
	return nil
}

type fakeDeadLetters struct{ perJob, perProject int }

func (d fakeDeadLetters) DLQDepth(context.Context, string, string) (int, error) { return d.perJob, nil }

func (d fakeDeadLetters) DLQDepthByProject(context.Context, string) (int, error) {
	return d.perProject, nil
}

type fakeTx struct{}

func (fakeTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}
func (fakeTx) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, nil } //nolint:nilnil // The fake answers with nothing on purpose.
func (fakeTx) QueryRow(context.Context, string, ...any) pgx.Row        { return nil }

func testJob() *domain.Job {
	return &domain.Job{ID: "job-1", ProjectID: "proj-1", Enabled: true}
}

func testRun(key string) *domain.JobRun {
	return &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateQueued, IdempotencyKey: key}
}

func TestTrigger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("RUNS-001 a trigger of an enabled job enqueues one new run", func(t *testing.T) {
		t.Parallel()
		q := &fakeQueue{}
		got, err := runs.NewTriggerer(&fakeStore{}, q).Trigger(ctx, runs.TriggerRequest{Run: testRun(""), Job: testJob()})
		require.NoError(t, err)
		assert.False(t, got.Existing)
		assert.Equal(t, "run-1", got.Run.ID)
		assert.Len(t, q.enqueued, 1)
		assert.Zero(t, q.inTx)
	})

	t.Run("RUNS-001 a trigger with a transaction enqueues inside it", func(t *testing.T) {
		t.Parallel()
		q := &fakeQueue{}
		_, err := runs.NewTriggerer(&fakeStore{}, q).Trigger(ctx, runs.TriggerRequest{Run: testRun(""), Tx: fakeTx{}})
		require.NoError(t, err)
		assert.Equal(t, 1, q.inTx)
	})

	t.Run("RUNS-002 a job that is missing or belongs to another project creates no run", func(t *testing.T) {
		t.Parallel()
		require.ErrorIs(t, runs.CheckJob(nil), runs.ErrJobNotFound)

		q := &fakeQueue{}
		other := testJob()
		other.ProjectID = "proj-2"
		_, err := runs.NewTriggerer(&fakeStore{}, q).Trigger(ctx, runs.TriggerRequest{Run: testRun(""), Job: other})
		require.ErrorIs(t, err, runs.ErrJobNotFound)
		assert.Empty(t, q.enqueued)
	})

	for _, tc := range []struct {
		name    string
		enabled bool
		paused  bool
		reason  runs.InvalidReason
	}{
		{name: "paused", enabled: true, paused: true, reason: runs.ReasonJobPaused},
		{name: "disabled", enabled: false, reason: runs.ReasonJobDisabled},
		{name: "disabled and paused", enabled: false, paused: true, reason: runs.ReasonJobDisabled},
	} {
		t.Run("RUNS-004 a "+tc.name+" job is an invalid trigger with a reason", func(t *testing.T) {
			t.Parallel()
			job := testJob()
			job.Enabled, job.Paused = tc.enabled, tc.paused
			q := &fakeQueue{}

			_, err := runs.NewTriggerer(&fakeStore{}, q).Trigger(ctx, runs.TriggerRequest{Run: testRun(""), Job: job})

			require.ErrorIs(t, err, runs.ErrInvalidTrigger)
			var invalid *runs.InvalidTriggerError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, tc.reason, invalid.Reason)
			assert.Empty(t, q.enqueued)
		})
	}

	t.Run("RUNS-020 a held key returns the existing run", func(t *testing.T) {
		t.Parallel()
		first := &domain.JobRun{ID: "run-first", Status: domain.RunStateRunning}
		s := &fakeStore{byKey: map[string]*domain.JobRun{"job-1/k": first}}

		got, err := runs.NewTriggerer(s, &fakeQueue{err: domain.ErrIdempotencyConflict}).
			Trigger(ctx, runs.TriggerRequest{Run: testRun("k")})

		require.NoError(t, err)
		assert.True(t, got.Existing)
		assert.Equal(t, "run-first", got.Run.ID)
	})

	t.Run("TRIG-047 a source with a derived key learns that its run exists", func(t *testing.T) {
		t.Parallel()
		_, err := runs.NewTriggerer(nil, &fakeQueue{err: domain.ErrIdempotencyConflict}).
			Trigger(ctx, runs.TriggerRequest{Run: testRun("schedule:s:t"), Deferred: true})
		require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
	})

	t.Run("a waiting run is admitted and stored without the queue", func(t *testing.T) {
		t.Parallel()
		s, q := &fakeStore{}, &fakeQueue{}
		run := testRun("")
		run.Status = domain.RunStateWaiting
		admitted := 0

		_, err := runs.NewTriggerer(s, q).Trigger(ctx, runs.TriggerRequest{
			Run:   run,
			Admit: func(context.Context, store.DBTX) error { admitted++; return nil },
		})

		require.NoError(t, err)
		assert.Equal(t, 1, admitted)
		assert.Len(t, s.created, 1)
		assert.Empty(t, q.enqueued)
	})
}

func TestTriggerDeadLetterLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	full := func(perJob, perProject int) runs.Option {
		return runs.WithDeadLetterLimit(runs.DeadLetterLimit{
			Store:  fakeDeadLetters{perJob: perJob, perProject: perProject},
			Limits: deadletter.Limits{MaxPerJob: 2, MaxPerProject: 5, Policy: deadletter.Reject},
		})
	}

	t.Run("a full job or project cap refuses the trigger", func(t *testing.T) {
		t.Parallel()
		for _, depths := range [][2]int{{2, 2}, {0, 5}} {
			q := &fakeQueue{}
			_, err := runs.NewTriggerer(&fakeStore{}, q, full(depths[0], depths[1])).
				Trigger(ctx, runs.TriggerRequest{Run: testRun("")})
			require.ErrorIs(t, err, runs.ErrDeadLetterFull)
			require.ErrorIs(t, err, runs.ErrLimitReached)
			assert.Empty(t, q.enqueued)
		}
	})

	t.Run("a repeated key replays its run while the cap is full", func(t *testing.T) {
		t.Parallel()
		s := &fakeStore{byKey: map[string]*domain.JobRun{"job-1/k": {ID: "run-first"}}}
		got, err := runs.NewTriggerer(s, &fakeQueue{}, full(2, 2)).Trigger(ctx, runs.TriggerRequest{Run: testRun("k")})
		require.NoError(t, err)
		assert.True(t, got.Existing)
	})

	t.Run("a trigger accepted earlier still creates its run", func(t *testing.T) {
		t.Parallel()
		q := &fakeQueue{}
		_, err := runs.NewTriggerer(nil, q, full(2, 2)).Trigger(ctx, runs.TriggerRequest{Run: testRun(""), Deferred: true})
		require.NoError(t, err)
		assert.Len(t, q.enqueued, 1)
	})
}

type fakeBatchQueue struct {
	err    error
	writes [][]*domain.JobRun
}

func (q *fakeBatchQueue) EnqueueAcceptedBatchInTx(_ context.Context, _ store.DBTX, accepted []*domain.JobRun) error {
	q.writes = append(q.writes, accepted)
	return q.err
}

func TestTriggerAcceptedBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	full := runs.WithDeadLetterLimit(runs.DeadLetterLimit{
		Store:  fakeDeadLetters{perJob: 9, perProject: 9},
		Limits: deadletter.Limits{MaxPerJob: 1, MaxPerProject: 1, Policy: deadletter.Reject},
	})

	t.Run("DUR-373 accepted runs are one write past a full dead-letter cap", func(t *testing.T) {
		t.Parallel()
		single, batch := &fakeQueue{}, &fakeBatchQueue{}
		accepted := []*domain.JobRun{testRun("a"), testRun("b")}

		err := runs.NewTriggerer(nil, single, full, runs.WithBatchQueue(batch)).TriggerAcceptedBatch(ctx, fakeTx{}, accepted)

		require.NoError(t, err)
		assert.Equal(t, [][]*domain.JobRun{accepted}, batch.writes)
		assert.Empty(t, single.enqueued)
	})

	t.Run("DUR-373 a refused write is returned to the caller", func(t *testing.T) {
		t.Parallel()
		batch := &fakeBatchQueue{err: domain.ErrIdempotencyConflict}

		err := runs.NewTriggerer(nil, &fakeQueue{}, runs.WithBatchQueue(batch)).
			TriggerAcceptedBatch(ctx, fakeTx{}, []*domain.JobRun{testRun("a")})

		require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
	})

	t.Run("DUR-373 a waiting run is not written in a batch", func(t *testing.T) {
		t.Parallel()
		batch := &fakeBatchQueue{}
		waiting := testRun("a")
		waiting.Status = domain.RunStateWaiting

		err := runs.NewTriggerer(nil, &fakeQueue{}, runs.WithBatchQueue(batch)).
			TriggerAcceptedBatch(ctx, fakeTx{}, []*domain.JobRun{waiting})

		require.Error(t, err)
		assert.Empty(t, batch.writes)
	})
}
