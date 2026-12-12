package usage

import (
	"context"
	"reflect"
	"time"
)

// CostRecord is a daily run cost aggregate for one organization and project.
// The cost reads sum these rows.
type CostRecord struct {
	ID        string
	OrgID     string
	ProjectID string
	// RunID is the run that spent it, for a record being written.
	RunID            string
	PeriodDate       time.Time
	RunsCount        int64
	ComputeCostMicro int64
	UsageTokensTotal int64
	UsageCostMicro   int64
	// ReportedCostMicro is what runs reported they spent themselves. The cost reads fill
	// it, it is never written from a record, and it is never part of a priced total.
	ReportedCostMicro int64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// CostStore is the data access for run cost records and the cost reads.
type CostStore interface {
	GetProjectOrgID(ctx context.Context, projectID string) (string, error)
	UpsertCostRecord(ctx context.Context, rec *CostRecord) error
	GetOrgCostForPeriod(ctx context.Context, orgID string, from, to time.Time) ([]CostRecord, error)
}

var _ CostStore = (*CostPGStore)(nil)

func costStoreIsNil(store CostStore) bool {
	if store == nil {
		return true
	}
	v := reflect.ValueOf(store)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
