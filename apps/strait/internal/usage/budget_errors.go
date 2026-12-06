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
)

// Budget error codes for the REST body.
const (
	CodeBudgetExhausted = "budget_exhausted"
	CodeBudgetHeld      = "budget_held"
	CodeBudgetInvalid   = "budget_invalid"
)

// BudgetError is the shared shape of the budget errors. Budgets are built after P1; the
// types exist now so callers and REST can match them.
type BudgetError struct {
	kind error
	code string
	// BudgetIDs lists every budget that caused the refusal (USE-Q6).
	BudgetIDs []string
	// Reason is a short reason code for the receipt.
	Reason string
	// LimitMicro and SpendMicro are the budget and the spend when a project
	// budget refused the call. Both are zero for errors that carry no amounts.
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
	if e.LimitMicro != 0 || e.SpendMicro != 0 {
		return fmt.Sprintf("%v: %s (spent %d of %d microusd)", e.kind, e.Reason, e.SpendMicro, e.LimitMicro)
	}
	if len(e.BudgetIDs) == 0 {
		return fmt.Sprintf("%v: %s", e.kind, e.Reason)
	}
	return fmt.Sprintf("%v: %s (budgets %s)", e.kind, e.Reason, strings.Join(e.BudgetIDs, ", "))
}

// Is matches the sentinel for this kind of budget error.
func (e *BudgetError) Is(target error) bool { return target == e.kind }

// Code is the stable machine code for the REST body.
func (e *BudgetError) Code() string { return e.code }
