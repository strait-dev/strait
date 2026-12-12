package usage

import (
	"context"
	"errors"
	"sync"
	"time"
)

// fakeCostStore is an in-memory CostStore. It counts calls so tests can assert
// how many writes a recorder made.
type fakeCostStore struct {
	mu sync.Mutex

	orgByProject map[string]string
	orgErr       error

	upsertErr   error
	upsertCalls int
	records     []CostRecord

	orgCost    map[string][]CostRecord
	orgCostErr error
}

var _ CostStore = (*fakeCostStore)(nil)

func newFakeCostStore() *fakeCostStore {
	return &fakeCostStore{orgByProject: map[string]string{}, orgCost: map[string][]CostRecord{}}
}

func (f *fakeCostStore) GetProjectOrgID(_ context.Context, projectID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.orgErr != nil {
		return "", f.orgErr
	}
	return f.orgByProject[projectID], nil
}

func (f *fakeCostStore) UpsertCostRecord(_ context.Context, rec *CostRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upsertCalls++
	if f.upsertErr != nil {
		return f.upsertErr
	}
	f.records = append(f.records, *rec)
	return nil
}

func (f *fakeCostStore) GetOrgCostForPeriod(_ context.Context, orgID string, from, to time.Time) ([]CostRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.orgCostErr != nil {
		return nil, f.orgCostErr
	}
	var out []CostRecord
	for i := range f.orgCost[orgID] {
		r := &f.orgCost[orgID][i]
		if !r.PeriodDate.Before(from) && !r.PeriodDate.After(to) {
			out = append(out, *r)
		}
	}
	return out, nil
}

// durableFakeStore adds the durable dedup write the recorder prefers when a run
// ID is present. It dedups by idempotency key and can fail a set number of
// writes before succeeding.
type durableFakeStore struct {
	*fakeCostStore

	durableCalls int
	failFirst    int
	failWith     error
	keys         map[string]struct{}
	modes        []string
}

func newDurableFakeStore() *durableFakeStore {
	return &durableFakeStore{fakeCostStore: newFakeCostStore(), keys: map[string]struct{}{}, failWith: errors.New("transient durable write failure")}
}

func (d *durableFakeStore) RecordCostEvent(_ context.Context, rec *CostRecord, key, mode string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.durableCalls++
	if d.failFirst > 0 {
		d.failFirst--
		return false, d.failWith
	}
	if _, dup := d.keys[key]; dup {
		return false, nil
	}
	d.keys[key] = struct{}{}
	d.modes = append(d.modes, mode)
	d.records = append(d.records, *rec)
	return true, nil
}

// boundedFakeStore adds the bounded org read the CSV export requires and
// records the row limit it was asked for.
type boundedFakeStore struct {
	*fakeCostStore

	rows       []CostRecord
	limitAsked int
}

func (b *boundedFakeStore) GetOrgCostForPeriodLimited(_ context.Context, _ string, _, _ time.Time, limit int) ([]CostRecord, error) {
	b.limitAsked = limit
	if len(b.rows) > limit {
		return b.rows[:limit], nil
	}
	return b.rows, nil
}
