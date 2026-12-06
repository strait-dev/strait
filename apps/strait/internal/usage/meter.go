package usage

import (
	"fmt"
	"time"
)

// Meter names one counter the Usage module records for a project.
type Meter string

// The meters Strait records (USE-Q2). Cost meters hold integer microusd (USE-Q13).
const (
	MeterRuns        Meter = "runs"
	MeterTurns       Meter = "turns"
	MeterActions     Meter = "actions"
	MeterComputeCost Meter = "compute_cost"
	MeterTokenCost   Meter = "token_cost"
)

var allMeters = []Meter{MeterRuns, MeterTurns, MeterActions, MeterComputeCost, MeterTokenCost}

// Meters returns every meter in a stable order. The caller owns the slice.
func Meters() []Meter {
	out := make([]Meter, len(allMeters))
	copy(out, allMeters)
	return out
}

// ParseMeter returns the meter named s, or an error naming s when it is unknown.
func ParseMeter(s string) (Meter, error) {
	m := Meter(s)
	if !m.Valid() {
		return "", fmt.Errorf("unknown meter %q", s)
	}
	return m, nil
}

// Valid reports whether m is one of the recorded meters.
func (m Meter) Valid() bool {
	for _, known := range allMeters {
		if m == known {
			return true
		}
	}
	return false
}

// Unit is the unit name that goes with a meter amount (USE-Q13).
func (m Meter) Unit() string {
	switch m {
	case MeterRuns:
		return "runs"
	case MeterTurns:
		return "turns"
	case MeterActions:
		return "actions"
	case MeterComputeCost, MeterTokenCost:
		return "microusd"
	default:
		return ""
	}
}

// Period is a UTC calendar window that a run limit counts in (USE-Q16).
type Period string

const (
	PeriodDay   Period = "day"
	PeriodMonth Period = "month"
)

// Window is the half-open UTC range [Start, End) of one period.
type Window struct {
	Period Period
	Start  time.Time
	End    time.Time
}

// WindowAt returns the UTC calendar day or month that contains t. The window ends at
// the instant the limit resets, so End is also the reset time carried by ErrOverLimit.
func WindowAt(p Period, t time.Time) Window {
	t = t.UTC()
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	switch p {
	case PeriodMonth:
		start := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
		return Window{Period: p, Start: start, End: start.AddDate(0, 1, 0)}
	default:
		return Window{Period: PeriodDay, Start: day, End: day.AddDate(0, 0, 1)}
	}
}

// Day truncates t to the UTC calendar day used as the usage_daily key.
func Day(t time.Time) time.Time {
	return WindowAt(PeriodDay, t).Start
}
