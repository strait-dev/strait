package usage

import (
	"cmp"
	"context"
	"maps"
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
	// uncalled counts the claims recorded as made without a call.
	uncalled int
}

type fakeBudgetHold struct {
	domain.CostHold

	open       bool
	releasedBy string
}

// fakeBudgetData is the in-memory budget storage. Its transactions only roll back, so it
// proves decisions and not locking: that is covered against Postgres.
type fakeBudgetData struct {
	BudgetData

	mu  sync.Mutex
	set domain.CostBudgetSet
	// use answers what a budget has used. Nil means what the fake ledger holds.
	use     func(domain.CostUseQuery) domain.CostUse
	queries []domain.CostUseQuery

	setErr, useErr, txErr error
	// trimmed lists the runs whose move into dead_letter carried the dead-letter limits.
	trimmed []string
	// reportCap is the project's max_reported_cost_per_run_microusd. Zero is the default.
	reportCap int64

	// deadLetters is how many dead letters the job and the project hold, and masked how
	// many of them were hidden to make room.
	deadLetters, masked int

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

func (f *fakeBudgetData) InBudgetTx(ctx context.Context, fn func(context.Context, BudgetTx) error) error {
	if f.txErr != nil {
		return f.txErr
	}
	restore := f.snapshot()
	err := fn(ctx, f)
	if err != nil {
		restore()
	}
	return err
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

func (f *fakeBudgetData) CostBudgetsForRun(ctx context.Context, scope store.ProjectScope, runID string) (string, domain.CostBudgetSet, error) {
	jobID, err := f.RunJobID(ctx, scope, runID)
	if err != nil {
		return "", domain.CostBudgetSet{}, err
	}
	set, err := f.CostBudgetsForJob(ctx, scope, jobID)
	return jobID, set, err
}

func (f *fakeBudgetData) RunJobID(_ context.Context, _ store.ProjectScope, runID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if run, ok := f.runs[runID]; ok {
		return run.jobID, nil
	}
	return "", nil
}

func (f *fakeBudgetData) LockPipelineOfRun(context.Context, store.ProjectScope, string) (bool, error) {
	return false, nil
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
	for key := range f.charges {
		charge := f.charges[key]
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

// ReserveCostBudgets decides as the counter statement does, over what SumCostUse says.
func (f *fakeBudgetData) ReserveCostBudgets(ctx context.Context, scope store.ProjectScope, admission domain.CostAdmission) (domain.CostAdmissionCheck, error) {
	if f.txErr != nil {
		return domain.CostAdmissionCheck{}, f.txErr
	}
	res := admission.Reservation
	approved, err := f.ApprovedCostBudgets(ctx, scope, res.RunID)
	if err != nil {
		return domain.CostAdmissionCheck{}, err
	}
	check := domain.CostAdmissionCheck{Reserved: true}
	for i := range admission.Budgets {
		window := &admission.Budgets[i]
		budget := window.Budget
		if budget.OnBreach != domain.CostBudgetBlock && slices.Contains(approved, budget.ID) {
			continue
		}
		query := domain.CostUseQuery{
			Organization: budget.Scope == domain.CostBudgetOrganization,
			ExcludeRunID: res.RunID, From: window.From, To: window.To,
		}
		if budget.Period == domain.CostPeriodRun {
			query.RunID = res.RunID
		} else if budget.Scope == domain.CostBudgetJob {
			query.JobID = res.JobID
		}
		use, err := f.SumCostUse(ctx, scope, query, BudgetCostGrace)
		if err != nil {
			return domain.CostAdmissionCheck{}, err
		}
		check.Budgets = append(check.Budgets, domain.CostBudgetUse{BudgetID: budget.ID, Use: use})
		if saturatingAdd(use.SpentMicroUSD, use.ReservedMicroUSD) > budget.LimitMicroUSD-max(admission.EstimateMicroUSD, 1) {
			check.Reserved = false
		}
	}
	if check.Reserved {
		return check, f.ReserveRunCost(ctx, scope, res, admission.ChargeKey)
	}
	return check, nil
}

// ReadCostBudgetCounters has none, so spend is summed from the fake ledger.
func (f *fakeBudgetData) ReadCostBudgetCounters(context.Context, store.ProjectScope, []domain.CostBudgetWindow) (map[string]domain.CostUse, error) {
	return nil, nil //nolint:nilnil // the fake has no row and no error
}

func (f *fakeBudgetData) SeedCostBudgetCounters(context.Context, store.ProjectScope, []domain.CostBudgetWindow) error {
	return nil
}

func (f *fakeBudgetData) ExpireCostReservations(context.Context, store.ProjectScope, bool, string, time.Duration) (int64, error) {
	return 0, nil
}

func (f *fakeBudgetData) DeleteCostReservation(_ context.Context, _ store.ProjectScope, runID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.reservations, runID)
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
	for key := range f.charges {
		charge := f.charges[key]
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

// SettleCostCounted has no counters, so it reads none: spend is summed from the fake ledger.
func (f *fakeBudgetData) SettleCostCounted(ctx context.Context, scope store.ProjectScope, charge domain.CostCharge,
	_ []domain.CostBudgetWindow,
) (recorded bool, uses map[string]domain.CostUse, err error) {
	recorded, err = f.SettleCost(ctx, scope, charge)
	return recorded, nil, err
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
	hold.HeldGeneration = f.runs[hold.RunID].generation
	f.holds[hold.RunID] = &fakeBudgetHold{CostHold: hold, open: true}
	return nil
}

func (f *fakeBudgetData) AnnounceQueuedWorkflowRun(context.Context, store.ProjectScope, string) error {
	return nil
}

func (f *fakeBudgetData) RecordUncalledClaim(_ context.Context, _ store.ProjectScope, runID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[runID].uncalled++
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

func (f *fakeBudgetData) UpdateRunStatusTrimmed(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, limits store.DLQLimits) error {
	if err := f.UpdateRunStatus(ctx, id, from, to, fields); err != nil {
		return err
	}
	if to == domain.RunStateDeadLetter && limits != (store.DLQLimits{}) {
		f.mu.Lock()
		f.trimmed = append(f.trimmed, id)
		f.mu.Unlock()
	}
	return nil
}

func (f *fakeBudgetData) DLQDepth(context.Context, string, string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deadLetters, nil
}

func (f *fakeBudgetData) DLQDepthByProject(context.Context, string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deadLetters, nil
}

func (f *fakeBudgetData) MaskOldestDLQRow(context.Context, string, string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.masked++
	return "oldest", nil
}

// A budget stop ends one run at a time, so the batch reads and writes of the cap are not used.
func (f *fakeBudgetData) DLQDepths(context.Context, []domain.DLQScope) (domain.DLQCounts, error) {
	return domain.DLQCounts{}, nil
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

func (f *fakeBudgetData) snapshot() func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	runs := map[string]fakeBudgetRun{}
	for id, run := range f.runs {
		runs[id] = *run
	}
	holds := map[string]fakeBudgetHold{}
	for id, hold := range f.holds {
		holds[id] = *hold
	}
	reservations, charges, breaches := maps.Clone(f.reservations), maps.Clone(f.charges), maps.Clone(f.breaches)
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		for id, run := range runs {
			*f.runs[id] = run
		}
		clear(f.holds)
		for id := range holds {
			hold := holds[id]
			f.holds[id] = &hold
		}
		f.reservations, f.charges, f.breaches = reservations, charges, breaches
	}
}

func (f *fakeBudgetData) read(hold *fakeBudgetHold) domain.CostHold {
	out := hold.CostHold
	out.RunState, out.RunGeneration = f.runs[hold.RunID].state, f.runs[hold.RunID].generation
	return out
}
