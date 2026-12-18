package domain

import (
	"slices"
	"time"
)

// CostBudgetScope is whose spend a cost budget limits.
type CostBudgetScope string

// The budget scopes. A project, job or agent budget belongs to one project; an
// organization budget spans every project of the organization.
const (
	CostBudgetOrganization CostBudgetScope = "organization"
	CostBudgetProject      CostBudgetScope = "project"
	CostBudgetJob          CostBudgetScope = "job"
	CostBudgetAgent        CostBudgetScope = "agent"
)

// CostBudgetPeriod is what a cost budget's limit counts over.
type CostBudgetPeriod string

// The budget periods. A run period limits one run; a day or month begins at local
// midnight in the timezone of the budget's project, or of its organization.
const (
	CostPeriodRun   CostBudgetPeriod = "run"
	CostPeriodDay   CostBudgetPeriod = "day"
	CostPeriodMonth CostBudgetPeriod = "month"
)

// Valid reports whether p is a budget period.
func (p CostBudgetPeriod) Valid() bool {
	return slices.Contains([]CostBudgetPeriod{CostPeriodRun, CostPeriodDay, CostPeriodMonth}, p)
}

// CostBudgetAction is what happens to a run that a breached budget applies to.
type CostBudgetAction string

// The budget actions, from least to most restrictive: warn lets the run go on and
// announces the breach, hold pauses it for a person, and block ends it.
const (
	CostBudgetWarn  CostBudgetAction = "warn"
	CostBudgetHold  CostBudgetAction = "hold"
	CostBudgetBlock CostBudgetAction = "block"
)

// Valid reports whether a is a budget action.
func (a CostBudgetAction) Valid() bool { return a.Rank() > 0 }

// The ranks of the budget actions. Zero is no action.
const (
	costRankWarn = iota + 1
	costRankHold
	costRankBlock
)

// Rank orders the actions: the higher rank wins when several budgets are breached.
func (a CostBudgetAction) Rank() int {
	switch a {
	case CostBudgetWarn:
		return costRankWarn
	case CostBudgetHold:
		return costRankHold
	case CostBudgetBlock:
		return costRankBlock
	default:
		return 0
	}
}

// CostBudget limits the spend of one scope in one period.
type CostBudget struct {
	ID string `json:"id"`
	// OrganizationID is set on an organization budget only.
	OrganizationID string `json:"organization_id,omitempty"`
	// ProjectID is set on every other budget.
	ProjectID string          `json:"project_id,omitempty"`
	Scope     CostBudgetScope `json:"scope"`
	// ScopeID is the job or agent of a job or agent budget.
	ScopeID       string           `json:"scope_id,omitempty"`
	Period        CostBudgetPeriod `json:"period"`
	LimitMicroUSD int64            `json:"limit_microusd"`
	OnBreach      CostBudgetAction `json:"on_breach"`
	CreatedAt     time.Time        `json:"created_at"`
	UpdatedAt     time.Time        `json:"updated_at"`
}

// CostBudgetSet is the budgets that apply to the runs of one job, and the timezones
// their days and months begin in.
type CostBudgetSet struct {
	Budgets []CostBudget
	// OrgKey identifies the project's organization, or is empty when it has none.
	OrgKey          string
	ProjectTimezone string
	OrgTimezone     string
	// Now is the database clock when the set was read. It picks the day or month a
	// decision counts, so a process whose clock is off counts the same one.
	Now time.Time
}

// CostUseQuery selects the spend and reservations one budget counts.
type CostUseQuery struct {
	// Organization counts every project of the project's organization.
	Organization bool
	// JobID counts one job's runs.
	JobID string
	// RunID counts what one run spent, in any period.
	RunID string
	// From and To bound a day or month: spend at or after From and before To.
	From time.Time
	To   time.Time
	// ExcludeRunID leaves out the reservation of the run being decided on.
	ExcludeRunID string
}

// CostUse is what a budget has used: what was recorded, and what claimed runs are
// expected to record.
type CostUse struct {
	SpentMicroUSD    int64
	ReservedMicroUSD int64
}

// CostBudgetWindow is a budget as it applies now: the day or month it counts, and the
// timezone that day or month begins in. A run budget has no window.
type CostBudgetWindow struct {
	Budget   CostBudget
	From     time.Time
	To       time.Time
	Timezone string
}

// CostBudgetUse is what one budget has used.
type CostBudgetUse struct {
	BudgetID string
	Use      CostUse
}

// CostAdmission asks to reserve a claimed run's expected cost if no budget is breached.
type CostAdmission struct {
	Reservation CostReservation
	// ChargeKey is the ledger key of the run's own price: a run already charged under it
	// reserves nothing.
	ChargeKey string
	// EstimateMicroUSD is the job's average run cost, or 0 when it has no history.
	EstimateMicroUSD int64
	Budgets          []CostBudgetWindow
}

// CostAdmissionCheck is the answer to a CostAdmission.
type CostAdmissionCheck struct {
	// Reserved reports that no budget is breached and the reservation was written.
	Reserved bool
	// Unseeded reports that a budget's counter does not cover its window: seed it and ask
	// again. Nothing was written.
	Unseeded bool
	// Budgets is what each budget the run has no approval to pass has used, without the
	// run's own reservation.
	Budgets []CostBudgetUse
}

// CostReservation is the cost a claimed run is expected to record.
type CostReservation struct {
	RunID string
	// JobID or WorkflowID is the run's definition: exactly one is set.
	JobID           string
	WorkflowID      string
	ClaimGeneration int64
	AmountMicroUSD  int64
}

// CostCharge is one cost a run recorded. Key makes recording it again do nothing.
type CostCharge struct {
	Key            string
	OrganizationID string
	RunID          string
	ExecutionMode  string
	AmountMicroUSD int64
	// Meter is the usage meter AmountMicroUSD is added to; empty is compute_cost.
	Meter UsageMeter
	// TokenMicroUSD is added to the token_cost meter. Budgets do not count it.
	TokenMicroUSD int64
	At            time.Time
	// KeepReservation leaves the run's reservation in place: the run is still working.
	KeepReservation bool
}

// CostExecutionModeReported marks a cost a run reported about itself, as opposed to the
// price Strait records for running it.
const CostExecutionModeReported = "reported"

// CostRun is what a cost report needs to know about the run it is for.
type CostRun struct {
	JobID      string
	State      RunStateName
	Attempt    int
	Generation int64
}

// CostHold is a run that a budget paused for a person.
type CostHold struct {
	RunID     string `json:"run_id"`
	ProjectID string `json:"project_id"`
	JobID     string `json:"job_id"`
	// WorkflowID is set, in place of JobID, for a workflow run.
	WorkflowID string    `json:"workflow_id,omitempty"`
	BudgetIDs  []string  `json:"budget_ids"`
	Reason     string    `json:"reason"`
	HeldAt     time.Time `json:"held_at"`
	// ApprovedBudgetIDs are the budgets a person let this run pass.
	ApprovedBudgetIDs []string `json:"approved_budget_ids,omitempty"`
	// RunState and RunGeneration are the run's state and claim generation when the hold
	// was read.
	RunState      RunStateName `json:"run_state,omitempty"`
	RunGeneration int64        `json:"-"`
	// HeldGeneration is the claim generation the hold left the run at, or 0 when the hold
	// does not say.
	HeldGeneration int64 `json:"-"`
}

// Holds reports whether the run is still paused by this hold. A run that moved on since,
// also one that a person resumed and paused again, is not the budget's to release.
func (h CostHold) Holds() bool {
	return h.RunState == RunStatePaused && (h.HeldGeneration == 0 || h.HeldGeneration == h.RunGeneration)
}

// CostBreach announces that a budget was breached. PeriodKey names the period and
// limit it is announced once for.
type CostBreach struct {
	Budget    CostBudget
	PeriodKey string
	// ProjectID and RunID are the project and run whose spend breached it.
	ProjectID string
	RunID     string
	// SpentMicroUSD is left out of an organization budget's announcement, which is
	// delivered to one project.
	SpentMicroUSD int64
}
