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

	ReportedCostMicro int64 `json:"reported_cost_microusd" doc:"What runs reported they spent themselves that day. It is never charged for and is not part of spend_microusd."`
}

// CostService reads run cost history, per-project cost allocation, and the CSV
// export.
type CostService struct {
	costs CostStore
}

// NewCostService returns a service over the store. It returns nil for a nil store.
func NewCostService(costs CostStore) *CostService {
	if costStoreIsNil(costs) {
		return nil
	}
	return &CostService{costs: costs}
}

// GetCostHistory returns one entry per day between from and to for an org, with
// zero entries for days that have no cost rows.
func (s *CostService) GetCostHistory(ctx context.Context, orgID string, from, to time.Time) ([]CostHistoryEntry, error) {
	records, err := s.costs.GetOrgCostForPeriod(ctx, orgID, from, to)
	if err != nil {
		return nil, fmt.Errorf("getting cost history: %w", err)
	}

	dayMap := make(map[string]*CostHistoryEntry)
	for i := range records {
		r := &records[i]
		dateStr := r.PeriodDate.Format("2006-01-02")
		if entry, ok := dayMap[dateStr]; ok {
			entry.RunsCount += r.RunsCount
			entry.SpendMicro += r.ComputeCostMicro
			entry.ReportedCostMicro += r.ReportedCostMicro
		} else {
			dayMap[dateStr] = &CostHistoryEntry{
				Date:       dateStr,
				RunsCount:  r.RunsCount,
				SpendMicro: r.ComputeCostMicro,

				ReportedCostMicro: r.ReportedCostMicro,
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
