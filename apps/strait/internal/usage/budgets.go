package usage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
)

// Reason codes of a budget refusal or hold.
const (
	// ReasonBudgetReached means at least one budget has used up its limit.
	ReasonBudgetReached = "budget_reached"
	// ReasonRunEstimateExceedsBudget means no budget is used up, but the job's average run
	// cost is more than what one of them has left.
	ReasonRunEstimateExceedsBudget = "run_estimate_exceeds_budget"
)

// BudgetCostGrace is how long a run that ended keeps its reservation counted while its
// cost is still being recorded.
const BudgetCostGrace = time.Minute

var (
	// ErrBudgetHoldNotPaused means the held run is no longer paused, so there is nothing
	// to approve.
	ErrBudgetHoldNotPaused = errors.New("budget hold: run is not paused")
	// ErrBudgetApprovalForbidden means a budget holds the run that the approver does not
	// cover: see BudgetApprover.
	ErrBudgetApprovalForbidden = errors.New("budget hold: the approver does not cover every budget holding the run")
)

// JobCostEstimator returns the average cost of a job's recent runs. An estimate
// with a zero sample count is a flat-rate placeholder, not history.
type JobCostEstimator interface {
	GetJobCostEstimate(ctx context.Context, jobID string) (*domain.JobCostEstimate, error)
}

// BudgetTx is the budget data one transaction reads and writes. *store.Queries
// implements it.
type BudgetTx interface {
	CostBudgetsForJob(ctx context.Context, scope store.ProjectScope, jobID string) (domain.CostBudgetSet, error)
	// CostBudgetsForRun is RunJobID and CostBudgetsForJob in one round trip: the run's job, and
	// the budgets that apply to a run of it.
	CostBudgetsForRun(ctx context.Context, scope store.ProjectScope, runID string) (string, domain.CostBudgetSet, error)
	RunJobID(ctx context.Context, scope store.ProjectScope, runID string) (string, error)
	// LockPipelineOfRun reports whether the run is one of a paused pipeline run, which then stays
	// paused until the transaction ends.
	LockPipelineOfRun(ctx context.Context, scope store.ProjectScope, runID string) (bool, error)
	LockRunForCost(ctx context.Context, scope store.ProjectScope, runID string) (domain.CostRun, error)
	SumReportedRunCost(ctx context.Context, scope store.ProjectScope, runID, keyPrefix string) (int64, error)
	GetProjectSettings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error)
	SumCostUse(ctx context.Context, scope store.ProjectScope, query domain.CostUseQuery, grace time.Duration) (domain.CostUse, error)
	ReserveCostBudgets(ctx context.Context, scope store.ProjectScope, admission domain.CostAdmission) (domain.CostAdmissionCheck, error)
	ReadCostBudgetCounters(ctx context.Context, scope store.ProjectScope, budgets []domain.CostBudgetWindow) (map[string]domain.CostUse, error)
	ExpireCostReservations(ctx context.Context, scope store.ProjectScope, organization bool, exceptRunID string, grace time.Duration) (int64, error)
	DeleteCostReservation(ctx context.Context, scope store.ProjectScope, runID string) error
	ReserveRunCost(ctx context.Context, scope store.ProjectScope, res domain.CostReservation, chargeKey string) error
	SettleCost(ctx context.Context, scope store.ProjectScope, charge domain.CostCharge) (bool, error)
	// SettleCostCounted is SettleCost that reads the counters of budgets in the same round trip.
	SettleCostCounted(ctx context.Context, scope store.ProjectScope, charge domain.CostCharge,
		budgets []domain.CostBudgetWindow) (bool, map[string]domain.CostUse, error)
	AnnounceCostBreach(ctx context.Context, scope store.ProjectScope, breach domain.CostBreach) (bool, error)
	OpenCostHold(ctx context.Context, scope store.ProjectScope, hold domain.CostHold) error
	// RecordUncalledClaim keeps a claim that was held before its call from being charged.
	RecordUncalledClaim(ctx context.Context, scope store.ProjectScope, runID string) error
	// AnnounceQueuedWorkflowRun sends the ready event of a workflow run the transaction queued.
	AnnounceQueuedWorkflowRun(ctx context.Context, scope store.ProjectScope, runID string) error
	CloseCostHold(ctx context.Context, scope store.ProjectScope, runID, releasedBy string, approved []string) (bool, error)
	GetCostHold(ctx context.Context, scope store.ProjectScope, runID string) (domain.CostHold, error)
	ApprovedCostBudgets(ctx context.Context, scope store.ProjectScope, runID string) ([]string, error)
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	// UpdateRunStatusTrimmed moves a run and, into dead_letter, hides what the limits overflow in
	// the same transaction.
	UpdateRunStatusTrimmed(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, limits store.DLQLimits) error
	// The dead-letter cap counts and hides in the transaction that stops a run.
	deadletter.Store
}

// BudgetData is the budget storage seam. NewPGBudgetStore is the Postgres adapter.
type BudgetData interface {
	BudgetTx
	// InBudgetTx runs fn in one transaction.
	InBudgetTx(ctx context.Context, fn func(ctx context.Context, tx BudgetTx) error) error
	// SeedCostBudgetCounters fills counters from the ledger in a transaction of its own.
	SeedCostBudgetCounters(ctx context.Context, scope store.ProjectScope, budgets []domain.CostBudgetWindow) error

	UpsertCostBudget(ctx context.Context, scope store.ProjectScope, budget domain.CostBudget) (domain.CostBudget, error)
	ListCostBudgets(ctx context.Context, scope store.ProjectScope) ([]domain.CostBudget, error)
	DeleteCostBudget(ctx context.Context, scope store.ProjectScope, id string) error
	UpsertOrgCostBudget(ctx context.Context, scope store.OrgScope, budget domain.CostBudget) (domain.CostBudget, error)
	ListOrgCostBudgets(ctx context.Context, scope store.OrgScope) ([]domain.CostBudget, error)
	DeleteOrgCostBudget(ctx context.Context, scope store.OrgScope, id string) error
	GetOrgCostTimezone(ctx context.Context, scope store.OrgScope) (string, error)
	SetOrgCostTimezone(ctx context.Context, scope store.OrgScope, timezone string) error

	ListCostHolds(ctx context.Context, scope store.ProjectScope, limit int) ([]domain.CostHold, error)
	ListOpenCostHolds(ctx context.Context, system store.SystemScope, afterRunID string, limit int) ([]domain.CostHold, error)
	DeleteStaleCostReservations(ctx context.Context, system store.SystemScope, grace time.Duration) (int64, error)
}

type pgBudgetStore struct{ *store.Queries }

var _ BudgetData = pgBudgetStore{}

// NewPGBudgetStore returns the Postgres budget storage over queries.
func NewPGBudgetStore(queries *store.Queries) BudgetData { return pgBudgetStore{Queries: queries} }

// InBudgetTx implements BudgetData.
func (s pgBudgetStore) InBudgetTx(ctx context.Context, fn func(ctx context.Context, tx BudgetTx) error) error {
	// A workflow run a hold releases is announced in the transaction, which a cold queue route runs again.
	return s.RunInTxAnnouncingWorkflows(ctx, func(ctx context.Context, q *store.Queries) error { return fn(ctx, q) })
}

// Budgets keeps cost budgets and decides what they let runs do.
type Budgets struct {
	data       BudgetData
	logger     *slog.Logger
	estimator  JobCostEstimator
	thresholds *ThresholdNotifier
	deadLetter *deadletter.Cap
	now        func() time.Time
}

// NewBudgets returns the budgets over data. It returns nil for nil data; a nil *Budgets
// admits every run.
func NewBudgets(data BudgetData, logger *slog.Logger) *Budgets {
	if data == nil {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Budgets{data: data, logger: logger, now: time.Now}
}

// WithThresholds makes admission report the 80, 90, and 100 percent crossings of
// project and job budgets through n. Reports are advisory and never change a decision.
func (b *Budgets) WithThresholds(n *ThresholdNotifier) *Budgets {
	if b != nil {
		b.thresholds = n
	}
	return b
}

// WithDeadLetterCap applies the dead-letter cap to runs a block budget ends.
func (b *Budgets) WithDeadLetterCap(limit *deadletter.Cap) *Budgets {
	if b != nil {
		b.deadLetter = limit
	}
	return b
}

// WithEstimator makes admission also stop a run whose job's average cost is more than
// what a budget has left. Without it only what was used is compared.
func (b *Budgets) WithEstimator(e JobCostEstimator) *Budgets {
	if b != nil {
		b.estimator = e
	}
	return b
}

// BudgetStatus is a budget with what its current period has used.
type BudgetStatus struct {
	domain.CostBudget

	// SpentMicroUSD and PercentUsed are zero for a run budget, which limits each run.
	SpentMicroUSD int64   `json:"spent_microusd"`
	PercentUsed   float64 `json:"percent_used"`
	// ResetsAt is when the current day or month ends.
	ResetsAt *time.Time `json:"resets_at,omitempty"`
}

// validateBudget refuses a definition the module does not enforce with a *BudgetError
// (ErrBudgetInvalid).
func validateBudget(budget domain.CostBudget) error {
	if !budget.Period.Valid() {
		return NewBudgetInvalid("period must be 'run', 'day', or 'month'")
	}
	if !budget.OnBreach.Valid() {
		return NewBudgetInvalid("on_breach must be 'block', 'hold', or 'warn'")
	}
	if budget.LimitMicroUSD < 0 {
		return NewBudgetInvalid("limit_microusd must not be negative")
	}
	return nil
}

// SetProjectBudget creates or changes a budget of the project or of one of its jobs.
func (b *Budgets) SetProjectBudget(ctx context.Context, scope store.ProjectScope, budget domain.CostBudget) (domain.CostBudget, error) {
	if budget.Scope == "" {
		budget.Scope = domain.CostBudgetProject
	}
	switch budget.Scope {
	case domain.CostBudgetProject:
		if budget.ScopeID != "" {
			return domain.CostBudget{}, NewBudgetInvalid("a project budget takes no scope_id")
		}
	case domain.CostBudgetJob:
		if budget.ScopeID == "" {
			return domain.CostBudget{}, NewBudgetInvalid("a job budget needs the job id in scope_id")
		}
	default:
		return domain.CostBudget{}, NewBudgetInvalid("scope must be 'project' or 'job'")
	}
	if err := validateBudget(budget); err != nil {
		return domain.CostBudget{}, err
	}
	return b.data.UpsertCostBudget(ctx, scope, budget)
}

// ListProjectBudgets returns the project's own budgets and what each has used.
//
//nolint:gocognit // one pass over the budgets with their usage
func (b *Budgets) ListProjectBudgets(ctx context.Context, scope store.ProjectScope) ([]BudgetStatus, error) {
	budgets, err := b.data.ListCostBudgets(ctx, scope)
	if err != nil {
		return nil, err
	}
	statuses := make([]BudgetStatus, 0, len(budgets))
	for i := range budgets {
		budget := &budgets[i]
		status := BudgetStatus{CostBudget: *budget}
		if budget.Period != domain.CostPeriodRun {
			set, err := b.data.CostBudgetsForJob(ctx, scope, budget.ScopeID)
			if err != nil {
				return nil, err
			}
			window, err := budgetWindow(budget.Period, set.ProjectTimezone, b.instant(set))
			if err != nil {
				return nil, err
			}
			use, err := b.data.SumCostUse(ctx, scope, domain.CostUseQuery{JobID: budget.ScopeID, From: window.From, To: window.To}, BudgetCostGrace)
			if err != nil {
				return nil, err
			}
			status.SpentMicroUSD = use.SpentMicroUSD
			status.ResetsAt = &window.To
			if budget.LimitMicroUSD > 0 {
				status.PercentUsed = float64(use.SpentMicroUSD) / float64(budget.LimitMicroUSD) * 100
			}
		}
		statuses = append(statuses, status)
	}
	return statuses, nil
}

// ProjectMonth returns the project's own monthly budget, or nil when it has none, and
// what the project spent this month.
func (b *Budgets) ProjectMonth(ctx context.Context, scope store.ProjectScope) (*domain.CostBudget, int64, error) {
	budgets, err := b.data.ListCostBudgets(ctx, scope)
	if err != nil {
		return nil, 0, err
	}
	var month *domain.CostBudget
	for i := range budgets {
		budget := &budgets[i]
		if budget.Scope == domain.CostBudgetProject && budget.Period == domain.CostPeriodMonth {
			month = &budgets[i]
		}
	}
	set, err := b.data.CostBudgetsForJob(ctx, scope, "")
	if err != nil {
		return nil, 0, err
	}
	window, err := budgetWindow(domain.CostPeriodMonth, set.ProjectTimezone, b.instant(set))
	if err != nil {
		return nil, 0, err
	}
	use, err := b.data.SumCostUse(ctx, scope, domain.CostUseQuery{From: window.From, To: window.To}, BudgetCostGrace)
	if err != nil {
		return nil, 0, err
	}
	return month, use.SpentMicroUSD, nil
}

// DeleteProjectBudget removes one of the project's budgets.
func (b *Budgets) DeleteProjectBudget(ctx context.Context, scope store.ProjectScope, id string) error {
	return b.data.DeleteCostBudget(ctx, scope, id)
}

// SetOrgBudget creates or changes a budget that spans the organization's projects.
func (b *Budgets) SetOrgBudget(ctx context.Context, scope store.OrgScope, budget domain.CostBudget) (domain.CostBudget, error) {
	budget.Scope = domain.CostBudgetOrganization
	if err := validateBudget(budget); err != nil {
		return domain.CostBudget{}, err
	}
	return b.data.UpsertOrgCostBudget(ctx, scope, budget)
}

// ListOrgBudgets returns the organization's budgets.
func (b *Budgets) ListOrgBudgets(ctx context.Context, scope store.OrgScope) ([]domain.CostBudget, error) {
	return b.data.ListOrgCostBudgets(ctx, scope)
}

// DeleteOrgBudget removes one of the organization's budgets.
func (b *Budgets) DeleteOrgBudget(ctx context.Context, scope store.OrgScope, id string) error {
	return b.data.DeleteOrgCostBudget(ctx, scope, id)
}

// OrgTimezone returns where the organization's budget days and months begin.
func (b *Budgets) OrgTimezone(ctx context.Context, scope store.OrgScope) (string, error) {
	return b.data.GetOrgCostTimezone(ctx, scope)
}

// SetOrgTimezone sets where the organization's budget days and months begin, as an IANA
// timezone name.
func (b *Budgets) SetOrgTimezone(ctx context.Context, scope store.OrgScope, timezone string) error {
	if timezone == "" || timezone == "Local" {
		return NewBudgetInvalid("timezone must be an IANA timezone name")
	}
	if _, err := time.LoadLocation(timezone); err != nil {
		return NewBudgetInvalid("timezone must be an IANA timezone name")
	}
	return b.data.SetOrgCostTimezone(ctx, scope, timezone)
}

// instant is when a decision over set is made: the database clock of the read.
// Only a store that keeps no clock leaves it to the process's.
func (b *Budgets) instant(set domain.CostBudgetSet) time.Time {
	if set.Now.IsZero() {
		return b.now()
	}
	return set.Now
}

// costWindow is the half-open range [From, To) of one budget period.
type costWindow struct {
	From, To time.Time
	// Key names the period.
	Key string
}

// budgetWindow returns the day or month that contains now in timezone, which is UTC when
// empty. A timezone that cannot be loaded is an error rather than a guess.
func budgetWindow(period domain.CostBudgetPeriod, timezone string, now time.Time) (costWindow, error) {
	location := time.UTC
	if timezone != "" {
		loaded, err := time.LoadLocation(timezone)
		if err != nil {
			return costWindow{}, fmt.Errorf("budget timezone %q: %w", timezone, err)
		}
		location = loaded
	}
	local := now.In(location)
	switch period {
	case domain.CostPeriodDay:
		from := startOfDay(local.Year(), local.Month(), local.Day(), location)
		to := startOfDay(local.Year(), local.Month(), local.Day()+1, location)
		return costWindow{From: from, To: to, Key: local.Format(time.DateOnly)}, nil
	case domain.CostPeriodMonth:
		from := startOfDay(local.Year(), local.Month(), 1, location)
		to := startOfDay(local.Year(), local.Month()+1, 1, location)
		return costWindow{From: from, To: to, Key: local.Format("2006-01")}, nil
	default:
		return costWindow{}, fmt.Errorf("budget period %q has no window", period)
	}
}

// startOfDay returns the first instant of a calendar day. Where the clocks skip midnight, time.Date may
// answer with an instant of the day before; the day then starts when the clocks change.
func startOfDay(year int, month time.Month, day int, location *time.Location) time.Time {
	const noon = 12
	start := time.Date(year, month, day, 0, 0, 0, 0, location)
	if start.Hour() > noon {
		_, start = start.ZoneBounds()
	}
	return start
}
