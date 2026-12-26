package insights

import (
	"context"
	"fmt"
	"time"

	"strait/internal/usage"
)

// CostReader is the read access the anomaly detector needs: an org's run cost
// rows over a period.
type CostReader interface {
	GetOrgCostForPeriod(ctx context.Context, orgID string, from, to time.Time) ([]usage.CostRecord, error)
}

// AnomalySeverity indicates the severity of a spending anomaly.
type AnomalySeverity string

const (
	AnomalySeverityWarning  AnomalySeverity = "warning"
	AnomalySeverityHigh     AnomalySeverity = "high"
	AnomalySeverityCritical AnomalySeverity = "critical"

	// anomalyBaselineDays is the minimum number of days of history required
	// before anomaly detection activates.
	anomalyBaselineDays = 7

	// Default spike ratio thresholds.
	spikeWarning  = 3.0
	spikeHigh     = 5.0
	spikeCritical = 10.0

	// DefaultAnomalyMinAmountMicroUSD is the default floor of an alert: $1 in a day.
	DefaultAnomalyMinAmountMicroUSD int64 = 1_000_000
	// MaxAnomalyMinAmountMicroUSD bounds the floor: $1,000,000 in a day.
	MaxAnomalyMinAmountMicroUSD int64 = 1_000_000_000_000
)

// AnomalyKind names the daily amount an alert is about. The amounts are judged separately
// and never added together.
type AnomalyKind string

const (
	// AnomalyKindSpend is the priced run cost.
	AnomalyKindSpend AnomalyKind = "spend"
	// AnomalyKindReportedCost is what runs reported they spent themselves.
	AnomalyKindReportedCost AnomalyKind = "reported_cost"
)

// AnomalyKinds lists every kind of alert.
func AnomalyKinds() []AnomalyKind { return []AnomalyKind{AnomalyKindSpend, AnomalyKindReportedCost} }

// AnomalyConfig is when a daily amount counts as a spike. The API and the anomaly monitor
// both get it from Service.ConfigFor, so they raise the same alerts.
type AnomalyConfig struct {
	WarningThreshold  float64
	CriticalThreshold float64
	// MinAmountMicroUSD is what today's amount must reach to raise an alert. Zero is no floor.
	MinAmountMicroUSD int64
}

// DefaultAnomalyConfig returns the config of an organization that set nothing.
func DefaultAnomalyConfig() AnomalyConfig {
	return AnomalyConfig{
		WarningThreshold:  spikeWarning,
		CriticalThreshold: spikeCritical,
		MinAmountMicroUSD: DefaultAnomalyMinAmountMicroUSD,
	}
}

// Severity grades a spike ratio that reached the warning threshold. It is the only severity
// rule. High starts at 5x with the default thresholds, and at the midpoint of the two
// thresholds otherwise.
func (c AnomalyConfig) Severity(ratio float64) AnomalySeverity {
	high := (c.WarningThreshold + c.CriticalThreshold) / 2
	if c.WarningThreshold == spikeWarning && c.CriticalThreshold == spikeCritical {
		high = spikeHigh
	}
	switch {
	case ratio >= c.CriticalThreshold:
		return AnomalySeverityCritical
	case ratio >= high:
		return AnomalySeverityHigh
	default:
		return AnomalySeverityWarning
	}
}

// AnomalyAlert describes a detected spending anomaly for an organization. SpikeRatio,
// TopContributor, and Severity are about the amount Kind names.
type AnomalyAlert struct {
	OrgID          string          `json:"organization_id"`
	Kind           AnomalyKind     `json:"kind" enum:"spend,reported_cost" doc:"Which amount spiked: spend (run cost) or reported_cost (what runs reported they spent themselves)."`
	TodaySpend     int64           `json:"today_spend"`
	Avg7dSpend     int64           `json:"avg_7d_spend"`
	SpikeRatio     float64         `json:"spike_ratio"`
	TopContributor string          `json:"top_contributor"`
	Severity       AnomalySeverity `json:"severity"`

	ReportedCostMicro      int64 `json:"reported_cost_microusd" doc:"What the organization's runs reported they spent today. It is never charged for and is not part of today_spend."`
	Avg7dReportedCostMicro int64 `json:"avg_7d_reported_cost_microusd" doc:"The daily average of reported cost over the 7 days before today. Zero when there is not enough history."`
}

// AnomalyDetector checks for spending spikes across organizations.
type AnomalyDetector struct {
	store  CostReader
	config AnomalyConfig
}

// NewAnomalyDetector creates a new anomaly detector with default thresholds.
func NewAnomalyDetector(store CostReader) *AnomalyDetector {
	return &AnomalyDetector{store: store, config: DefaultAnomalyConfig()}
}

// NewAnomalyDetectorWithConfig creates an anomaly detector with custom thresholds.
func NewAnomalyDetectorWithConfig(store CostReader, cfg AnomalyConfig) *AnomalyDetector {
	if cfg.WarningThreshold <= 0 {
		cfg.WarningThreshold = spikeWarning
	}
	if cfg.CriticalThreshold <= 0 {
		cfg.CriticalThreshold = spikeCritical
	}
	return &AnomalyDetector{store: store, config: cfg}
}

// DetectAnomalies checks all provided org IDs for spikes. It compares today's spend,
// and separately today's reported cost, against the rolling 7-day average and returns
// one alert for each that is at or above both the warning threshold and the floor.
func (d *AnomalyDetector) DetectAnomalies(ctx context.Context, orgIDs []string) ([]AnomalyAlert, error) {
	now := time.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	var alerts []AnomalyAlert

	for _, orgID := range orgIDs {
		found, err := d.detectForOrg(ctx, orgID, today)
		if err != nil {
			return nil, fmt.Errorf("detecting anomalies for org %s: %w", orgID, err)
		}
		alerts = append(alerts, found...)
	}

	return alerts, nil
}

func (d *AnomalyDetector) detectForOrg(ctx context.Context, orgID string, today time.Time) ([]AnomalyAlert, error) {
	// Fetch the last 8 days of usage: 7 historical days + today.
	windowStart := today.AddDate(0, 0, -anomalyBaselineDays)
	records, err := d.store.GetOrgCostForPeriod(ctx, orgID, windowStart, today)
	if err != nil {
		return nil, fmt.Errorf("getting usage for anomaly detection: %w", err)
	}

	todayStr := today.Format("2006-01-02")
	spend, reported := newDailyAmounts(), newDailyAmounts()
	for i := range records {
		r := &records[i]
		date := r.PeriodDate.Format("2006-01-02")
		if date == todayStr {
			spend.addToday(r.ProjectID, r.ComputeCostMicro)
			reported.addToday(r.ProjectID, r.ReportedCostMicro)
			continue
		}
		if !reportedOnly(*r) {
			spend.addDay(date, r.ComputeCostMicro)
		}
		reported.addDay(date, r.ReportedCostMicro)
	}

	figures := AnomalyAlert{
		OrgID:                  orgID,
		TodaySpend:             spend.today,
		Avg7dSpend:             spend.average(),
		ReportedCostMicro:      reported.today,
		Avg7dReportedCostMicro: reported.average(),
	}
	var alerts []AnomalyAlert
	for _, series := range []struct {
		kind    AnomalyKind
		amounts *dailyAmounts
	}{
		{AnomalyKindSpend, spend},
		{AnomalyKindReportedCost, reported},
	} {
		average := series.amounts.average()
		if average == 0 || series.amounts.today < d.config.MinAmountMicroUSD {
			continue
		}
		ratio := float64(series.amounts.today) / float64(average)
		if ratio < d.config.WarningThreshold {
			continue
		}
		alert := figures
		alert.Kind, alert.SpikeRatio = series.kind, ratio
		alert.TopContributor, alert.Severity = series.amounts.top, d.config.Severity(ratio)
		alerts = append(alerts, alert)
	}
	return alerts, nil
}

// dailyAmounts is one amount of an organization over the window: today's total, the project
// with the largest share of it, and the days before.
type dailyAmounts struct {
	today, topAmount, before int64
	top                      string
	days                     map[string]bool
}

func newDailyAmounts() *dailyAmounts { return &dailyAmounts{days: map[string]bool{}} }

func (a *dailyAmounts) addToday(projectID string, amount int64) {
	a.today += amount
	if amount > a.topAmount {
		a.top, a.topAmount = projectID, amount
	}
}

func (a *dailyAmounts) addDay(date string, amount int64) {
	a.before += amount
	a.days[date] = true
}

// average is the daily average before today, or zero until there are enough days to be a
// baseline.
func (a *dailyAmounts) average() int64 {
	if len(a.days) < anomalyBaselineDays {
		return 0
	}
	return a.before / int64(len(a.days))
}

// reportedOnly reports whether a row exists only because runs reported cost. Such a day
// says nothing about priced spend, so it does not count toward that baseline.
func reportedOnly(r usage.CostRecord) bool {
	return r.ReportedCostMicro > 0 && r.RunsCount == 0 && r.ComputeCostMicro == 0 && r.UsageCostMicro == 0
}
