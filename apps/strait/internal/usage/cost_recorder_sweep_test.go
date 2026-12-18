package usage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// owingStore is a cost store with debts, oldest first. A debt is gone once its cost is in the
// ledger, and a cost of refuses is never written.
type owingStore struct {
	*durableFakeStore

	debts   []store.OwedRunCost
	refuses map[string]bool
	tried   map[string]int
}

func (s *owingStore) RecordCostEvent(ctx context.Context, rec *CostRecord, key, mode string) (bool, error) {
	s.tried[rec.RunID]++
	if s.refuses[rec.RunID] {
		return false, errors.New("refused " + rec.RunID)
	}
	return s.durableFakeStore.RecordCostEvent(ctx, rec, key, mode)
}

func (s *owingStore) ListOwedRunCosts(_ context.Context, _ store.SystemScope, _ time.Duration, after store.OwedRunCost, limit int) ([]store.OwedRunCost, error) {
	var page []store.OwedRunCost
	for _, debt := range s.debts {
		if _, paid := s.keys[store.RunCostKey(debt.RunID)]; !paid && debt.OwedAt.After(after.OwedAt) && len(page) < limit {
			page = append(page, debt)
		}
	}
	return page, nil
}

func TestSweepOwedGoesPastFailedDebts_USE208(t *testing.T) {
	t.Parallel()
	// More debts than one page fail, and they are the oldest.
	const failing, good = owedCostBatch + 20, owedCostBatch + 30
	owing := &owingStore{durableFakeStore: newDurableFakeStore(), refuses: map[string]bool{}, tried: map[string]int{}}
	for i := range failing + good {
		id := fmt.Sprintf("run-%04d", i)
		owing.refuses[id] = i < failing
		owing.debts = append(owing.debts, store.OwedRunCost{ProjectID: "proj-1", RunID: id, OwedAt: time.Unix(int64(i+1), 0)})
	}
	recorder := newTestRecorder(t, owing, nil)

	swept, err := recorder.SweepOwed(t.Context())

	require.ErrorContains(t, err, fmt.Sprintf("%d not recorded", failing))
	require.ErrorContains(t, err, "refused run-0000")
	assert.Equal(t, good, swept)
	assert.Len(t, owing.records, good, "each debt that can be written is written once")
	for id, tries := range owing.tried {
		require.Equal(t, 1, tries, "%s is tried once in a sweep", id)
	}

	clear(owing.refuses)
	swept, err = recorder.SweepOwed(t.Context())
	require.NoError(t, err)
	assert.Equal(t, failing, swept, "a debt that failed is still owed")
	assert.Len(t, owing.records, failing+good)
}
