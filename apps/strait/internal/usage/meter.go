package usage

import (
	"time"

	"strait/internal/domain"
)

type (
	// Meter names one counter the Usage module records for a project.
	Meter = domain.UsageMeter
	// Period is a UTC calendar window that a run limit counts in.
	Period = domain.UsagePeriod
	// Window is the half-open UTC range [Start, End) of one period.
	Window = domain.UsageWindow
)

// The meters Strait records. Cost meters hold integer microusd.
const (
	MeterRuns        = domain.UsageMeterRuns
	MeterTurns       = domain.UsageMeterTurns
	MeterActions     = domain.UsageMeterActions
	MeterComputeCost = domain.UsageMeterComputeCost
	MeterTokenCost   = domain.UsageMeterTokenCost
	// MeterReportedCost holds what runs reported they spent.
	MeterReportedCost = domain.UsageMeterReportedCost
)

// The periods of a meter limit.
const (
	PeriodDay   = domain.UsagePeriodDay
	PeriodMonth = domain.UsagePeriodMonth
)

// Meters returns every meter in a stable order. The caller owns the slice.
func Meters() []Meter { return domain.UsageMeters() }

// ParseMeter returns the meter named s, or an error naming s when it is unknown.
func ParseMeter(s string) (Meter, error) { return domain.ParseUsageMeter(s) }

// WindowAt returns the UTC calendar day or month that contains t.
func WindowAt(p Period, t time.Time) Window { return domain.UsageWindowAt(p, t) }

// Day truncates t to the UTC calendar day used as the usage_daily key.
func Day(t time.Time) time.Time { return domain.UsageDay(t) }
