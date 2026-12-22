package workers

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// fakeAnswerStore keeps the batches and the answers stored alone. A task in locked or refused fails the batch it
// is in, as a held row and a text with a NUL character do.
type fakeAnswerStore struct {
	mu      sync.Mutex
	batches [][]store.WorkerAnswer
	solo    []store.WorkerAnswer
	locked  map[string]bool
	refused map[string]bool
	err     error
	// hold, when set, keeps every batch until it is closed.
	hold chan struct{}
	// reached counts the batches that got here, held or not.
	reached atomic.Int32
	// holdSolo does the same for the answers stored alone.
	holdSolo chan struct{}
}

func (f *fakeAnswerStore) RecordWorkerAnswers(_ context.Context, scope store.ProjectScope, answers []store.WorkerAnswer) ([]store.WorkerTaskReceipt, error) {
	f.reached.Add(1)
	if f.hold != nil {
		<-f.hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	receipts := make([]store.WorkerTaskReceipt, len(answers))
	for i := range answers {
		a := &answers[i]
		if a.ProjectID != scope.ProjectID() {
			return nil, fmt.Errorf("an answer of %s in a batch of %s", a.ProjectID, scope.ProjectID())
		}
		if f.locked[a.TaskID] {
			return nil, store.ErrWorkerTaskLocked
		}
		if f.refused[a.TaskID] {
			return nil, &pgconn.PgError{Code: "22P05"}
		}
		receipts[i] = store.WorkerTaskReceipt{Stored: true, EngineID: a.TaskID}
	}
	f.batches = append(f.batches, answers)
	return receipts, nil
}

func (f *fakeAnswerStore) RecordWorkerAnswer(_ context.Context, a store.WorkerAnswer) (store.WorkerTaskReceipt, error) {
	if f.holdSolo != nil {
		<-f.holdSolo
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.solo = append(f.solo, a)
	if f.refused[a.TaskID] {
		return store.WorkerTaskReceipt{}, &pgconn.PgError{Code: "22P05"}
	}
	return store.WorkerTaskReceipt{Stored: true, EngineID: a.TaskID}, nil
}

func newAnswer(projectID string) store.WorkerAnswer {
	return store.WorkerAnswer{TaskID: uuid.NewString(), RunID: uuid.NewString(), ProjectID: projectID, WorkerID: "w", Attempt: 1}
}

// recordTogether records answers so that all but the first share a batch, and returns what each got.
func recordTogether(t *testing.T, r *answerRecorder, db *fakeAnswerStore, answers []store.WorkerAnswer) (receipts []store.WorkerTaskReceipt, errs []error) {
	t.Helper()
	receipts, errs = make([]store.WorkerTaskReceipt, len(answers)), make([]error, len(answers))
	db.hold = make(chan struct{})
	wg := tasks.New(t)
	record := func(i int) { wg.Go(func() { receipts[i], errs[i] = r.record(t.Context(), answers[i]) }) }
	// The rest start once the first is in its statement, or it could take some of them along.
	record(0)
	require.Eventually(t, func() bool { return db.reached.Load() == 1 }, 5*time.Second, time.Millisecond)
	for i := 1; i < len(answers); i++ {
		record(i)
	}
	require.Eventually(t, func() bool { return r.group.Waiting() == len(answers)-1 }, 5*time.Second, time.Millisecond)
	close(db.hold)
	wg.Wait()
	return receipts, errs
}

func TestAnswerRecorder(t *testing.T) {
	t.Parallel()

	t.Run("WRK-212 results that arrive together share a statement, those of each project their own", func(t *testing.T) {
		t.Parallel()
		db := &fakeAnswerStore{}
		answers := make([]store.WorkerAnswer, 100)
		for i := range answers {
			answers[i] = newAnswer([]string{ackTestProject, "018f0000-0000-7000-8000-000000000002"}[i%2])
		}
		receipts, errs := recordTogether(t, newAnswerRecorder(db), db, answers)

		for i := range answers {
			require.NoError(t, errs[i])
			assert.Equal(t, store.WorkerTaskReceipt{Stored: true, EngineID: answers[i].TaskID}, receipts[i], "each caller gets its own receipt")
		}
		assert.Len(t, db.batches, 3, "the first alone, then one statement for each project")
		assert.Empty(t, db.solo)
	})

	t.Run("WRK-212 a locked and a refused result are stored alone, and keep no other back", func(t *testing.T) {
		t.Parallel()
		answers := make([]store.WorkerAnswer, 40)
		for i := range answers {
			answers[i] = newAnswer(ackTestProject)
		}
		db := &fakeAnswerStore{locked: map[string]bool{answers[7].TaskID: true}, refused: map[string]bool{answers[21].TaskID: true}}
		_, errs := recordTogether(t, newAnswerRecorder(db), db, answers)

		for i, err := range errs {
			if i == 21 {
				assert.True(t, valueRefused(err), "its caller is told of the refusal: %v", err)
				continue
			}
			require.NoError(t, err)
		}
		assert.Len(t, db.solo, 2)
	})

	t.Run("WRK-212 few results are stored alone at a time, and one that waits for its turn can give up", func(t *testing.T) {
		t.Parallel()
		db := &fakeAnswerStore{locked: map[string]bool{}, holdSolo: make(chan struct{})}
		r := newAnswerRecorder(db)
		wg := tasks.New(t)
		for range maxSoloResultWrites {
			held := newAnswer(ackTestProject)
			db.mu.Lock()
			db.locked[held.TaskID] = true
			db.mu.Unlock()
			wg.Go(func() {
				_, err := r.record(t.Context(), held)
				assert.NoError(t, err)
			})
		}
		require.Eventually(t, func() bool { return len(r.solo) == maxSoloResultWrites }, 5*time.Second, time.Millisecond)

		_, err := r.record(t.Context(), newAnswer(ackTestProject))
		require.NoError(t, err, "a result that shares a statement needs no turn")
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err = r.alone(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		close(db.holdSolo)
		wg.Wait()
	})

	t.Run("WRK-212 a statement that failed is told to every caller, who tries again", func(t *testing.T) {
		t.Parallel()
		away := errors.New("the database is away")
		db := &fakeAnswerStore{err: away}
		_, errs := recordTogether(t, newAnswerRecorder(db), db, []store.WorkerAnswer{newAnswer(ackTestProject), newAnswer(ackTestProject)})
		for _, err := range errs {
			require.ErrorIs(t, err, away)
		}
		assert.Empty(t, db.solo, "it is no fault of one answer")
	})
}

func TestResultPlaces(t *testing.T) {
	t.Parallel()

	t.Run("WRK-212 the results held beside the receive loops are bounded by number and by size", func(t *testing.T) {
		t.Parallel()
		var places resultPlaces
		_, ok := places.take(maxResultBytesBeside + 1)
		assert.False(t, ok)
		giveBack, ok := places.take(maxResultBytesBeside)
		require.True(t, ok)
		_, ok = places.take(1)
		assert.False(t, ok, "the bytes are taken")
		giveBack()
		for range maxResultsBeside {
			_, ok = places.take(1)
			require.True(t, ok)
		}
		_, ok = places.take(1)
		assert.False(t, ok, "the places are taken")
		_, ok = (*resultPlaces)(nil).take(1)
		assert.False(t, ok)
	})
}
