package domain

import (
	"fmt"
	"time"
)

// UsageMeter names one counter the Usage module records for a project.
type UsageMeter string

// The meters Strait records (USE-Q2). Cost meters hold integer microusd (USE-Q13).
const (
	UsageMeterRuns        UsageMeter = "runs"
	UsageMeterTurns       UsageMeter = "turns"
	UsageMeterActions     UsageMeter = "actions"
	UsageMeterComputeCost UsageMeter = "compute_cost"
	UsageMeterTokenCost   UsageMeter = "token_cost"
	// UsageMeterReportedCost is what runs say they spent themselves. Budgets count it;
	// pricing outside Strait must never charge for it.
	UsageMeterReportedCost UsageMeter = "reported_cost"
)

// The flat cost, in microusd, that a run records when it reaches a final state: one rate for
// a run that calls an HTTP endpoint and one for a run a connected worker executes. The cost
// of a run is written by the statement that moves it when no budget can apply to it, and by the
// cost recorder when one can.
const (
	HTTPRunCostMicroUSD   int64 = 20
	WorkerRunCostMicroUSD int64 = 20
)

var usageMeters = []UsageMeter{
	UsageMeterRuns, UsageMeterTurns, UsageMeterActions, UsageMeterComputeCost, UsageMeterTokenCost, UsageMeterReportedCost,
}

// UsageMeters returns every meter in a stable order. The caller owns the slice.
func UsageMeters() []UsageMeter {
	out := make([]UsageMeter, len(usageMeters))
	copy(out, usageMeters)
	return out
}

// ParseUsageMeter returns the meter named s, or an error naming s when it is unknown.
func ParseUsageMeter(s string) (UsageMeter, error) {
	m := UsageMeter(s)
	if !m.Valid() {
		return "", fmt.Errorf("unknown meter %q", s)
	}
	return m, nil
}

// Valid reports whether m is one of the recorded meters.
func (m UsageMeter) Valid() bool {
	for _, known := range usageMeters {
		if m == known {
			return true
		}
	}
	return false
}

// Unit is the unit name that goes with a meter amount (USE-Q13).
func (m UsageMeter) Unit() string {
	switch m {
	case UsageMeterRuns:
		return "runs"
	case UsageMeterTurns:
		return "turns"
	case UsageMeterActions:
		return "actions"
	case UsageMeterComputeCost, UsageMeterTokenCost, UsageMeterReportedCost:
		return "microusd"
	default:
		return ""
	}
}

// UsagePeriod is a UTC calendar window that a run limit counts in (USE-Q16).
type UsagePeriod string

// The periods of a meter limit.
const (
	UsagePeriodDay   UsagePeriod = "day"
	UsagePeriodMonth UsagePeriod = "month"
)

// UsageWindow is the half-open UTC range [Start, End) of one period.
type UsageWindow struct {
	Period UsagePeriod
	Start  time.Time
	End    time.Time
}

// UsageWindowAt returns the UTC calendar day or month that contains t. The window ends at
// the instant the limit resets, so End is also the reset time carried by ErrOverLimit.
func UsageWindowAt(p UsagePeriod, t time.Time) UsageWindow {
	t = t.UTC()
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	switch p {
	case UsagePeriodMonth:
		start := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
		return UsageWindow{Period: p, Start: start, End: start.AddDate(0, 1, 0)}
	default:
		return UsageWindow{Period: UsagePeriodDay, Start: day, End: day.AddDate(0, 0, 1)}
	}
}

// UsageDay truncates t to the UTC calendar day used as the usage_daily key.
func UsageDay(t time.Time) time.Time {
	return UsageWindowAt(UsagePeriodDay, t).Start
}
