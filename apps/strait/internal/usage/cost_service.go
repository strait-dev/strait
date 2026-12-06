package usage

import (
	"context"
	"fmt"
	"time"
)

// CostHistoryEntry is one day of run cost data.
type CostHistoryEntry struct {
	Date       string `json:"date"`
	RunsCount  int64  `json:"runs_count"`
	SpendMicro int64  `json:"spend_microusd"`
}

// ProjectBudgetResponse is the API response for a project budget.
type ProjectBudgetResponse struct {
	ProjectID          string  `json:"project_id"`
	MonthlyBudgetMicro int64   `json:"monthly_budget_microusd"`
	BudgetAction       string  `json:"budget_action"`
	CurrentSpendMicro  int64   `json:"current_spend_microusd"`
	PercentUsed        float64 `json:"percent_used"`
}

// CostService reads run cost history, per-project cost allocation, the CSV
// export, and reads and writes project budgets.
type CostService struct {
	costs   CostStore
	budgets BudgetStore
}

// NewCostService returns a service over the stores. It returns nil when either
// store is nil.
func NewCostService(costs CostStore, budgets BudgetStore) *CostService {
	if costStoreIsNil(costs) || budgets == nil {
		return nil
	}
	return &CostService{costs: costs, budgets: budgets}
}

// GetCostHistory returns one entry per day between from and to for an org, with
// zero entries for days that have no cost rows.
func (s *CostService) GetCostHistory(ctx context.Context, orgID string, from, to time.Time) ([]CostHistoryEntry, error) {
	records, err := s.costs.GetOrgCostForPeriod(ctx, orgID, from, to)
	if err != nil {
		return nil, fmt.Errorf("getting cost history: %w", err)
	}

	dayMap := make(map[string]*CostHistoryEntry)
	for _, r := range records {
		dateStr := r.PeriodDate.Format("2006-01-02")
		if entry, ok := dayMap[dateStr]; ok {
			entry.RunsCount += r.RunsCount
			entry.SpendMicro += r.ComputeCostMicro
		} else {
			dayMap[dateStr] = &CostHistoryEntry{
				Date:       dateStr,
				RunsCount:  r.RunsCount,
				SpendMicro: r.ComputeCostMicro,
			}
		}
	}

	entries := make([]CostHistoryEntry, 0, len(dayMap))
	for d := from; !d.After(to); d = d.AddDate(0, 0, 1) {
		dateStr := d.Format("2006-01-02")
		if entry, ok := dayMap[dateStr]; ok {
			entries = append(entries, *entry)
		} else {
			entries = append(entries, CostHistoryEntry{Date: dateStr})
		}
	}
	return entries, nil
}

// GetProjectCosts returns per-project cost allocations for an org.
func (s *CostService) GetProjectCosts(ctx context.Context, orgID string, from, to time.Time) ([]ProjectCostEntry, error) {
	return GetProjectCosts(ctx, s.costs, orgID, from, to)
}

// ExportCostCSV returns the CSV export of an org's run cost over the period.
func (s *CostService) ExportCostCSV(ctx context.Context, orgID string, from, to time.Time) ([]byte, error) {
	return ExportCSV(ctx, s.costs, orgID, ExportPeriod{From: from, To: to})
}

// GetProjectBudget returns the budget and the current month's spend for a project.
func (s *CostService) GetProjectBudget(ctx context.Context, projectID string) (*ProjectBudgetResponse, error) {
	budget, action, err := s.budgets.GetProjectBudget(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("getting project budget: %w", err)
	}

	spend, err := s.budgets.GetProjectPeriodSpend(ctx, projectID, budgetPeriodStart(time.Now().UTC()))
	if err != nil {
		return nil, fmt.Errorf("getting project period spend: %w", err)
	}

	var pct float64
	if budget > 0 {
		pct = float64(spend) / float64(budget) * 100
	}
	return &ProjectBudgetResponse{
		ProjectID:          projectID,
		MonthlyBudgetMicro: budget,
		BudgetAction:       action,
		CurrentSpendMicro:  spend,
		PercentUsed:        pct,
	}, nil
}

// SetProjectBudget validates and stores a project budget. A negative budget
// means no budget. An unknown action is rejected with a *BudgetError
// (ErrBudgetInvalid).
func (s *CostService) SetProjectBudget(ctx context.Context, projectID string, budgetMicro int64, action string) error {
	if !ValidBudgetAction(action) {
		return NewBudgetInvalid("budget_action must be 'reject', 'block', or 'notify'")
	}
	if budgetMicro < 0 {
		budgetMicro = -1
	}
	return s.budgets.SetProjectBudget(ctx, projectID, budgetMicro, action)
}
