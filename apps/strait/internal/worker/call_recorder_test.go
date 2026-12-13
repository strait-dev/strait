package worker

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/groupcommit"
	"strait/internal/store"
)

// fakeCallStore records the statements it is given. A run in ended takes no record.
type fakeCallStore struct {
	ended    []string
	batchErr error
	onBatch  func() // runs while a batch is under way

	mu      sync.Mutex
	batches [][]string
	singles []string
}

func (s *fakeCallStore) RecordCallsSent(ctx context.Context, _ store.SystemScope, calls []store.SentCall) ([]bool, error) {
	s.mu.Lock()
	ids := make([]string, len(calls))
	recorded := make([]bool, len(calls))
	for i := range calls {
		ids[i] = calls[i].RunID
		recorded[i] = !slices.Contains(s.ended, ids[i])
	}
	s.batches = append(s.batches, ids)
	s.mu.Unlock()
	if s.onBatch != nil {
		s.onBatch()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.batchErr != nil {
		return nil, s.batchErr
	}
	return recorded, nil
}

func (s *fakeCallStore) RecordCallSent(_ context.Context, _ store.ProjectScope, runID string, _ int64, _ store.CallVia) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.singles = append(s.singles, runID)
	return !slices.Contains(s.ended, runID), nil
}

func TestCallRecorder(t *testing.T) {
	t.Parallel()
	// behind records first, and the runs of ids while the record of first is under way.
	behind := func(t *testing.T, s *fakeCallStore, ids ...string) (recorded []bool) {
		t.Helper()
		recorder := newCallRecorder(s)
		release := make(chan struct{})
		s.onBatch = func() { <-release }
		recorded = make([]bool, len(ids))
		var wg conc.WaitGroup
		record := func(id string) bool {
			ok, err := recorder.record(context.Background(), store.SentCall{RunID: id})
			assert.NoError(t, err)
			return ok
		}
		wg.Go(func() { record("first") })
		synctest.Wait()
		for i, id := range ids {
			wg.Go(func() { recorded[i] = record(id) })
			synctest.Wait()
		}
		close(release)
		wg.Wait()
		assert.Zero(t, recorder.group.Waiting())
		return recorded
	}

	t.Run("RUNS-414 a call is recorded at once and the calls behind it share one statement", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := &fakeCallStore{ended: []string{"b"}}
			recorded := behind(t, s, "a", "b", "c")

			assert.Equal(t, [][]string{{"first"}, {"a", "b", "c"}}, s.batches)
			assert.Equal(t, []bool{true, false, true}, recorded, "each caller has the answer of its own run")
			assert.Empty(t, s.singles)
		})
	})

	t.Run("RUNS-414 a batch takes no more than its limit and the rest follow in order", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := &fakeCallStore{}
			ids := make([]string, groupcommit.MaxBatch+2)
			for i := range ids {
				ids[i] = strconv.Itoa(i)
			}
			recorded := behind(t, s, ids...)

			require.Len(t, s.batches, 3)
			assert.Equal(t, ids[:groupcommit.MaxBatch], s.batches[1])
			assert.Equal(t, ids[groupcommit.MaxBatch:], s.batches[2])
			assert.NotContains(t, recorded, false)
		})
	})

	t.Run("RUNS-415 a batch that fails is recorded one call at a time", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := &fakeCallStore{ended: []string{"b"}, batchErr: errors.New("could not obtain lock")}
			recorded := behind(t, s, "a", "b")

			assert.ElementsMatch(t, []string{"first", "a", "b"}, s.singles)
			assert.Equal(t, []bool{true, false}, recorded)
		})
	})

	t.Run("RUNS-415 a caller whose context ends does not fail the batch it leads", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			s := &fakeCallStore{onBatch: cancel}
			recorder := newCallRecorder(s)

			recorded, err := recorder.record(ctx, store.SentCall{RunID: "a"})
			require.NoError(t, err)
			assert.True(t, recorded)

			_, err = recorder.record(ctx, store.SentCall{RunID: "b"})
			require.ErrorIs(t, err, context.Canceled)
			assert.Len(t, s.batches, 1, "a call whose context is over is not recorded")
		})
	})

	t.Run("RUNS-415 a panic leaves the recorder to the next call", func(t *testing.T) {
		t.Parallel()
		s := &fakeCallStore{onBatch: func() { panic("broken") }}
		recorder := newCallRecorder(s)
		assert.Panics(t, func() { _, _ = recorder.record(context.Background(), store.SentCall{RunID: "a"}) })

		s.onBatch = nil
		recorded, err := recorder.record(context.Background(), store.SentCall{RunID: "b"})
		require.NoError(t, err)
		assert.True(t, recorded)
	})
}
