package usage

import (
	"errors"
	"fmt"
	"strings"
)

// Budget errors live in this file so the cost budget code can extend them
// without touching the limit errors.
var (
	ErrBudgetExhausted = errors.New("budget exhausted")
	ErrBudgetHeld      = errors.New("budget held")
	ErrBudgetInvalid   = errors.New("budget invalid")
	// ErrRunCostCapExceeded means a report would take a run past the cap its project sets
	// on reported cost. It is a rejected report, not a budget decision.
	ErrRunCostCapExceeded = errors.New("run cost cap exceeded")
)

// Budget error codes for the REST body.
const (
	CodeBudgetExhausted = "budget_exhausted"
	CodeBudgetHeld      = "budget_held"
	CodeBudgetInvalid   = "budget_invalid"

	CodeRunCostCapExceeded = "run_cost_cap_exceeded"
)

// RunCostCapError carries what a rejected report ran into.
type RunCostCapError struct {
	CapMicroUSD int64
	// EarlierMicroUSD is what earlier executions of the run reported, which counts
	// toward the cap.
	EarlierMicroUSD int64
}

// Error implements error.
func (e *RunCostCapError) Error() string {
	msg := fmt.Sprintf("%v: a run may report at most %d microusd in this project", ErrRunCostCapExceeded, e.CapMicroUSD)
	if e.EarlierMicroUSD > 0 {
		msg += fmt.Sprintf(", of which earlier executions reported %d", e.EarlierMicroUSD)
	}
	return msg
}

// Is matches ErrRunCostCapExceeded.
func (e *RunCostCapError) Is(target error) bool { return target == ErrRunCostCapExceeded }

// BudgetError is the shared shape of the budget errors.
type BudgetError struct {
	kind error
	code string
	// BudgetIDs lists every budget that caused the refusal (USE-Q6).
	BudgetIDs []string
	// Reason is a short reason code for the receipt.
	Reason string
	// LimitMicro and SpendMicro are the budget and what it has used when a project or job
	// budget refused the call. Both are zero for an organization budget, whose amounts
	// cover projects the caller may not read.
	LimitMicro int64
	SpendMicro int64
}

// WithAmounts records the budget and the spend that caused the refusal.
func (e *BudgetError) WithAmounts(limitMicro, spendMicro int64) *BudgetError {
	e.LimitMicro = limitMicro
	e.SpendMicro = spendMicro
	return e
}

// NewBudgetExhausted returns the error for a block budget that is used up.
func NewBudgetExhausted(reason string, budgetIDs ...string) *BudgetError {
	return &BudgetError{kind: ErrBudgetExhausted, code: CodeBudgetExhausted, BudgetIDs: budgetIDs, Reason: reason}
}

// NewBudgetHeld returns the error for a hold budget that holds the call for a person.
func NewBudgetHeld(reason string, budgetIDs ...string) *BudgetError {
	return &BudgetError{kind: ErrBudgetHeld, code: CodeBudgetHeld, BudgetIDs: budgetIDs, Reason: reason}
}

// NewBudgetInvalid returns the error for a budget definition that is rejected.
func NewBudgetInvalid(reason string) *BudgetError {
	return &BudgetError{kind: ErrBudgetInvalid, code: CodeBudgetInvalid, Reason: reason}
}

// Error implements error.
func (e *BudgetError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v: %s", e.kind, e.Reason)
	if len(e.BudgetIDs) > 0 {
		fmt.Fprintf(&b, " (budgets %s)", strings.Join(e.BudgetIDs, ", "))
	}
	if e.LimitMicro != 0 || e.SpendMicro != 0 {
		fmt.Fprintf(&b, " (used %d of %d microusd)", e.SpendMicro, e.LimitMicro)
	}
	return b.String()
}

// Is matches the sentinel for this kind of budget error.
func (e *BudgetError) Is(target error) bool { return target == e.kind }

// Code is the stable machine code for the REST body.
func (e *BudgetError) Code() string { return e.code }
