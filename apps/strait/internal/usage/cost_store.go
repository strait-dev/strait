package usage

import (
	"context"
	"reflect"
	"time"
)

// CostRecord is a daily run cost aggregate for one organization and project.
// Project budgets and the cost reads sum these rows.
type CostRecord struct {
	ID               string
	OrgID            string
	ProjectID        string
	PeriodDate       time.Time
	RunsCount        int64
	ComputeCostMicro int64
	UsageTokensTotal int64
	UsageCostMicro   int64
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// CostStore is the data access for run cost records and the cost reads.
type CostStore interface {
	GetProjectOrgID(ctx context.Context, projectID string) (string, error)
	UpsertCostRecord(ctx context.Context, rec *CostRecord) error
	GetOrgCostForPeriod(ctx context.Context, orgID string, from, to time.Time) ([]CostRecord, error)
}

// BudgetStore is the data access for project budgets. A budget of -1 means no
// budget is configured for the project.
type BudgetStore interface {
	GetProjectBudget(ctx context.Context, projectID string) (budgetMicro int64, action string, err error)
	SetProjectBudget(ctx context.Context, projectID string, budgetMicro int64, action string) error
	GetProjectPeriodSpend(ctx context.Context, projectID string, from time.Time) (int64, error)
}

var (
	_ CostStore   = (*CostPGStore)(nil)
	_ BudgetStore = (*CostPGStore)(nil)
)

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
