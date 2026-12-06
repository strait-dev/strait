package usage

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Sentinels for errors.Is. Each typed error below matches its sentinel.
var (
	ErrOverLimit       = errors.New("usage limit exceeded")
	ErrServiceDegraded = errors.New("usage service degraded")
	ErrBudgetExhausted = errors.New("budget exhausted")
	ErrBudgetHeld      = errors.New("budget held")
	ErrBudgetInvalid   = errors.New("budget invalid")
)

// Error codes carried by the typed errors. REST maps them to the response body.
const (
	CodeLimitExceeded   = "limit_exceeded"
	CodeServiceDegraded = "service_degraded"
	CodeBudgetExhausted = "budget_exhausted"
	CodeBudgetHeld      = "budget_held"
	CodeBudgetInvalid   = "budget_invalid"
)

// OverLimitError says a per-project limit from config refused an operation. It matches
// ErrOverLimit with errors.Is. REST maps it to 429 with the limit body (USE-Q1).
type OverLimitError struct {
	ProjectID string
	// Kind is the limit key that was hit, such as "runs_per_month" or "jobs".
	Kind string
	// Meter is set when the limit counts a meter. It is empty for a counted resource.
	Meter Meter
	// Limit is the configured maximum. Used is the amount counted before the refused call.
	Limit int64
	Used  int64
	// ResetAt is when the limit window ends. It is the zero time for a counted resource,
	// which has no period (USE-Q16).
	ResetAt time.Time
}

// Error implements error.
func (e *OverLimitError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "usage limit %s reached for project %s: used %d of %d", e.Kind, e.ProjectID, e.Used, e.Limit)
	if !e.ResetAt.IsZero() {
		fmt.Fprintf(&b, ", resets at %s", e.ResetAt.UTC().Format(time.RFC3339))
	}
	return b.String()
}

// Is makes errors.Is(err, ErrOverLimit) true.
func (e *OverLimitError) Is(target error) bool { return target == ErrOverLimit }

// Code is the stable machine code for the REST body.
func (e *OverLimitError) Code() string { return CodeLimitExceeded }

// DegradedError says the usage store could not answer, so a hard limit could not be
// checked. Hard limits fail closed (USE-Q8). REST maps it to 503. It matches
// ErrServiceDegraded with errors.Is and unwraps to the store error.
type DegradedError struct {
	Op  string
	Err error
}

// Error implements error.
func (e *DegradedError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("usage service degraded: %s", e.Op)
	}
	return fmt.Sprintf("usage service degraded: %s: %v", e.Op, e.Err)
}

// Unwrap returns the store error.
func (e *DegradedError) Unwrap() error { return e.Err }

// Is makes errors.Is(err, ErrServiceDegraded) true.
func (e *DegradedError) Is(target error) bool { return target == ErrServiceDegraded }

// Code is the stable machine code for the REST body.
func (e *DegradedError) Code() string { return CodeServiceDegraded }

func degraded(op string, err error) error { return &DegradedError{Op: op, Err: err} }

// BudgetError is the shared shape of the budget errors. Budgets are built after P1; the
// types exist now so callers and REST can match them.
type BudgetError struct {
	kind error
	code string
	// BudgetIDs lists every budget that caused the refusal (USE-Q6).
	BudgetIDs []string
	// Reason is a short reason code for the receipt.
	Reason string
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
	if len(e.BudgetIDs) == 0 {
		return fmt.Sprintf("%v: %s", e.kind, e.Reason)
	}
	return fmt.Sprintf("%v: %s (budgets %s)", e.kind, e.Reason, strings.Join(e.BudgetIDs, ", "))
}

// Is matches the sentinel for this kind of budget error.
func (e *BudgetError) Is(target error) bool { return target == e.kind }

// Code is the stable machine code for the REST body.
func (e *BudgetError) Code() string { return e.code }

// ConfigError says a usage limit value in config is invalid. Start fails with it and
// nothing is applied (USE-127). Key names the config key at fault.
type ConfigError struct {
	Key     string
	Message string
}

// Error implements error.
func (e *ConfigError) Error() string {
	return fmt.Sprintf("invalid usage limit config %s: %s", e.Key, e.Message)
}
