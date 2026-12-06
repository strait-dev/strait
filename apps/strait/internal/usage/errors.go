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
)

// Error codes carried by the typed errors. REST maps them to the response body.
const (
	CodeLimitExceeded   = "limit_exceeded"
	CodeServiceDegraded = "service_degraded"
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
