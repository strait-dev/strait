package usage

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

type fakeBudgetRun struct {
	state      domain.RunStateName
	generation int64
	attempt    int
	jobID      string
	failure    map[string]any
}

type fakeBudgetHold struct {
	domain.CostHold
	open       bool
	releasedBy string
}

// fakeBudgetData is the in-memory budget storage. It ignores transactions, so it proves
// decisions and not locking or rollback: those are covered against Postgres.
type fakeBudgetData struct {
	BudgetData

	mu  sync.Mutex
	set domain.CostBudgetSet
	// use answers what a budget has used. Nil means what the fake ledger holds.
	use     func(domain.CostUseQuery) domain.CostUse
	queries []domain.CostUseQuery
	locks   []string

	setErr, useErr, txErr error
	// reportCap is the project's max_reported_cost_per_run_microusd. Zero is the default.
	reportCap int64

	runs         map[string]*fakeBudgetRun
	reservations map[string]domain.CostReservation
	charges      map[string]domain.CostCharge
	breaches     map[string]domain.CostBreach
	holds        map[string]*fakeBudgetHold
	saved        []domain.CostBudget
}

func newFakeBudgetData(budgets ...domain.CostBudget) *fakeBudgetData {
	return &fakeBudgetData{
		set:          domain.CostBudgetSet{Budgets: budgets, OrgKey: "org-key"},
		runs:         map[string]*fakeBudgetRun{},
		reservations: map[string]domain.CostReservation{},
		charges:      map[string]domain.CostCharge{},
		breaches:     map[string]domain.CostBreach{},
		holds:        map[string]*fakeBudgetHold{},
	}
}

// spends makes every budget see the same recorded spend.
func (f *fakeBudgetData) spends(microUSD int64) *fakeBudgetData {
	f.use = func(domain.CostUseQuery) domain.CostUse { return domain.CostUse{SpentMicroUSD: microUSD} }
	return f
}

// claim adds a running run and returns its claim.
func (f *fakeBudgetData) claim(runID string) RunClaim {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[runID] = &fakeBudgetRun{state: domain.RunStateRunning, generation: 1, attempt: 1, jobID: "job-1"}
	return RunClaim{ProjectID: "proj-1", JobID: "job-1", RunID: runID, Generation: 1, State: domain.RunStateRunning}
}

func (f *fakeBudgetData) state(runID string) domain.RunStateName {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runs[runID].state
}

func (f *fakeBudgetData) InBudgetTx(ctx context.Context, fn func(context.Context, BudgetTx) error) error {
	if f.txErr != nil {
		return f.txErr
	}
	return fn(ctx, f)
}

func (f *fakeBudgetData) CostBudgetsForJob(_ context.Context, _ store.ProjectScope, jobID string) (domain.CostBudgetSet, error) {
	if f.setErr != nil {
		return domain.CostBudgetSet{}, f.setErr
	}
	set := f.set
	set.Budgets = slices.DeleteFunc(slices.Clone(f.set.Budgets), func(b domain.CostBudget) bool {
		return b.Scope == domain.CostBudgetJob && b.ScopeID != jobID
	})
	return set, nil
}

func (f *fakeBudgetData) RunJobID(_ context.Context, _ store.ProjectScope, runID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if run, ok := f.runs[runID]; ok {
		return run.jobID, nil
	}
	return "", nil
}

func (f *fakeBudgetData) LockRunForCost(_ context.Context, _ store.ProjectScope, runID string) (domain.CostRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.runs[runID]
	if !ok {
		return domain.CostRun{}, store.ErrRunNotFound
	}
	return domain.CostRun{JobID: run.jobID, State: run.state, Attempt: run.attempt, Generation: run.generation}, nil
}

func (f *fakeBudgetData) SumReportedRunCost(_ context.Context, _ store.ProjectScope, runID, keyPrefix string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var total int64
	for key, charge := range f.charges {
		if charge.RunID == runID && strings.HasPrefix(key, keyPrefix) {
			total = saturatingAdd(total, charge.AmountMicroUSD)
		}
	}
	return total, nil
}

func (f *fakeBudgetData) GetProjectSettings(_ context.Context, scope store.ProjectScope) (domain.ProjectSettings, error) {
	settings := domain.DefaultProjectSettings(scope.ProjectID())
	settings.MaxReportedCostPerRunMicroUSD = cmp.Or(f.reportCap, settings.MaxReportedCostPerRunMicroUSD)
	return settings, nil
}

func (f *fakeBudgetData) LockCostBudgets(_ context.Context, scope store.ProjectScope, orgKey string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.locks = append(f.locks, orgKey+"/"+scope.ProjectID())
	return nil
}

func (f *fakeBudgetData) SumCostUse(_ context.Context, _ store.ProjectScope, query domain.CostUseQuery, _ time.Duration) (domain.CostUse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, query)
	if f.useErr != nil {
		return domain.CostUse{}, f.useErr
	}
	if f.use != nil {
		return f.use(query), nil
	}
	var use domain.CostUse
	for _, charge := range f.charges {
		if query.RunID != "" && charge.RunID != query.RunID {
			continue
		}
		if !query.From.IsZero() && (charge.At.Before(query.From) || !charge.At.Before(query.To)) {
			continue
		}
		use.SpentMicroUSD = saturatingAdd(use.SpentMicroUSD, charge.AmountMicroUSD)
	}
	if query.RunID == "" {
		for runID, res := range f.reservations {
			if runID != query.ExcludeRunID && f.runs[runID].generation == res.ClaimGeneration {
				use.ReservedMicroUSD = saturatingAdd(use.ReservedMicroUSD, res.AmountMicroUSD)
			}
		}
	}
	return use, nil
}

func (f *fakeBudgetData) ReserveRunCost(_ context.Context, _ store.ProjectScope, res domain.CostReservation, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reservations[res.RunID] = res
	return nil
}

func (f *fakeBudgetData) SettleCost(_ context.Context, _ store.ProjectScope, charge domain.CostCharge) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !charge.KeepReservation {
		delete(f.reservations, charge.RunID)
	}
	if _, dup := f.charges[charge.Key]; dup {
		return false, nil
	}
	f.charges[charge.Key] = charge
	return true, nil
}

func (f *fakeBudgetData) AnnounceCostBreach(_ context.Context, _ store.ProjectScope, breach domain.CostBreach) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := breach.Budget.ID + "|" + breach.PeriodKey
	if _, dup := f.breaches[key]; dup {
		return false, nil
	}
	f.breaches[key] = breach
	return true, nil
}

func (f *fakeBudgetData) OpenCostHold(_ context.Context, scope store.ProjectScope, hold domain.CostHold) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	hold.ProjectID = scope.ProjectID()
	if before, ok := f.holds[hold.RunID]; ok {
		hold.ApprovedBudgetIDs = before.ApprovedBudgetIDs
	}
	f.holds[hold.RunID] = &fakeBudgetHold{CostHold: hold, open: true}
	return nil
}

func (f *fakeBudgetData) CloseCostHold(_ context.Context, _ store.ProjectScope, runID, releasedBy string, approved []string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	hold, ok := f.holds[runID]
	if !ok || !hold.open {
		return false, nil
	}
	hold.open, hold.releasedBy = false, releasedBy
	hold.ApprovedBudgetIDs = append(hold.ApprovedBudgetIDs, approved...)
	return true, nil
}

func (f *fakeBudgetData) read(hold *fakeBudgetHold) domain.CostHold {
	out := hold.CostHold
	out.RunState, out.RunGeneration = f.runs[hold.RunID].state, f.runs[hold.RunID].generation
	return out
}

func (f *fakeBudgetData) GetCostHold(_ context.Context, _ store.ProjectScope, runID string) (domain.CostHold, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	hold, ok := f.holds[runID]
	if !ok || !hold.open {
		return domain.CostHold{}, store.ErrCostHoldNotFound
	}
	return f.read(hold), nil
}

func (f *fakeBudgetData) ApprovedCostBudgets(_ context.Context, _ store.ProjectScope, runID string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if hold, ok := f.holds[runID]; ok {
		return slices.Clone(hold.ApprovedBudgetIDs), nil
	}
	return nil, nil
}

func (f *fakeBudgetData) UpdateRunStatus(_ context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.runs[id]
	if !ok || run.state != from {
		return store.ErrRunConflict
	}
	run.state, run.failure = to, fields
	// The store raises the generation whenever a run leaves its claim.
	if to == domain.RunStateQueued || to == domain.RunStateWaiting || to == domain.RunStatePaused {
		run.generation++
	}
	return nil
}

func (f *fakeBudgetData) ListOpenCostHolds(_ context.Context, _ store.SystemScope, after string, limit int) ([]domain.CostHold, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []domain.CostHold
	for runID, hold := range f.holds {
		if hold.open && runID > after {
			out = append(out, f.read(hold))
		}
	}
	slices.SortFunc(out, func(a, b domain.CostHold) int {
		if a.RunID < b.RunID {
			return -1
		}
		return 1
	})
	return out[:min(len(out), limit)], nil
}

func (f *fakeBudgetData) DeleteStaleCostReservations(context.Context, store.SystemScope, time.Duration) (int64, error) {
	return 0, nil
}

func (f *fakeBudgetData) UpsertCostBudget(_ context.Context, scope store.ProjectScope, budget domain.CostBudget) (domain.CostBudget, error) {
	budget.ProjectID, budget.ID = scope.ProjectID(), "budget-"+strconv.Itoa(len(f.saved)+1)
	f.saved = append(f.saved, budget)
	return budget, nil
}

func (f *fakeBudgetData) UpsertOrgCostBudget(_ context.Context, scope store.OrgScope, budget domain.CostBudget) (domain.CostBudget, error) {
	budget.OrganizationID, budget.ID = scope.OrgID(), "budget-"+strconv.Itoa(len(f.saved)+1)
	f.saved = append(f.saved, budget)
	return budget, nil
}

func (f *fakeBudgetData) SetOrgCostTimezone(_ context.Context, _ store.OrgScope, timezone string) error {
	f.set.OrgTimezone = timezone
	return nil
}
