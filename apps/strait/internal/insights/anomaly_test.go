package insights

import (
	"context"
	"testing"
	"time"

	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockAnomalyStore struct {
	usageRecords []usage.CostRecord
}

func (m *mockAnomalyStore) GetOrgCostForPeriod(_ context.Context, _ string, _, _ time.Time) ([]usage.CostRecord, error) {
	return m.usageRecords, nil
}

func TestAnomalyDetector_DetectAnomalies_NoHistory(t *testing.T) {
	t.Run("INS-073 no history returns no alert and no division by zero", func(t *testing.T) {
		store := &mockAnomalyStore{}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Empty(t, alerts)
	})
}

func TestAnomalyDetector_DetectAnomalies_Spike(t *testing.T) {
	t.Run("INS-070 spend over the warning multiple raises a warning that names the top contributor", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		// Create 7 days of history with spend of 1000 per day.
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
				UsageCostMicro:   0,
			})
		}
		// Today: 5000 (5x the average).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 5000,
			UsageCostMicro:   0,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)

		alert := alerts[0]
		assert.Equal(t, "org-1",
			alert.
				OrgID,
		)
		assert.Equal(t, AnomalySeverityHigh,

			alert.
				Severity)
		assert.InDelta(t, 5.0,
			alert.SpikeRatio, 1e-9,
		)
	})
}

func TestAnomalyDetector_DetectAnomalies_NoSpike(t *testing.T) {
	t.Run("INS-072 spend under the warning multiple raises no alert", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 2000 (2x, below threshold).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 2000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Empty(t, alerts)
	})
}

func TestAnomalyDetector_DetectAnomalies_IgnoresUsageCost(t *testing.T) {
	t.Run("INS-075 usage cost is ignored, only compute cost counts", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:          "org-usage",
				ProjectID:      "proj-a",
				PeriodDate:     today.AddDate(0, 0, -i),
				UsageCostMicro: 1_000,
			})
		}
		records = append(records, usage.CostRecord{
			OrgID:          "org-usage",
			ProjectID:      "proj-a",
			PeriodDate:     today,
			UsageCostMicro: 6_000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-usage"})
		require.NoError(t,
			err)
		require.Empty(t, alerts)
	})
}

func TestAnomalyDetector_ReportedCost(t *testing.T) {
	now := time.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	// history has days of priced spend, each day before today.
	history := func(days int) []usage.CostRecord {
		var records []usage.CostRecord
		for i := 1; i <= days; i++ {
			records = append(records, usage.CostRecord{ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i), ComputeCostMicro: 1000})
		}
		return records
	}
	detect := func(t *testing.T, records []usage.CostRecord) []AnomalyAlert {
		t.Helper()
		alerts, err := NewAnomalyDetector(&mockAnomalyStore{usageRecords: records}).DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t, err)
		return alerts
	}

	t.Run("INS-075 USE-061 an alert shows reported cost apart from the spend and the ratio", func(t *testing.T) {
		alerts := detect(t, append(history(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 5000, ReportedCostMicro: 70_000},
			usage.CostRecord{ProjectID: "proj-b", PeriodDate: today, ReportedCostMicro: 1},
		))

		require.Len(t, alerts, 1)
		assert.Equal(t, AnomalyKindSpend, alerts[0].Kind)
		assert.Equal(t, int64(5000), alerts[0].TodaySpend)
		assert.Equal(t, int64(70_001), alerts[0].ReportedCostMicro)
		assert.InDelta(t, 5.0, alerts[0].SpikeRatio, 1e-9)
		assert.Equal(t, "proj-a", alerts[0].TopContributor)
	})

	// reportedHistory has days on which runs reported 100 and spend was 1000.
	reportedHistory := func(days int) []usage.CostRecord {
		records := history(days)
		for i := range records {
			records[i].ReportedCostMicro = 100
		}
		return records
	}

	t.Run("INS-070 USE-061 a spike in reported cost raises an alert of its own", func(t *testing.T) {
		alerts := detect(t, append(reportedHistory(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 1000},
			usage.CostRecord{ProjectID: "proj-b", PeriodDate: today, ReportedCostMicro: 500},
		))

		assert.Equal(t, []AnomalyAlert{{
			OrgID: "org-1", Kind: AnomalyKindReportedCost, SpikeRatio: 5, Severity: AnomalySeverityHigh,
			TopContributor: "proj-b", TodaySpend: 1000, Avg7dSpend: 1000,
			ReportedCostMicro: 500, Avg7dReportedCostMicro: 100,
		}}, alerts)
	})

	t.Run("INS-070 USE-061 spend and reported cost that both spike raise one alert each", func(t *testing.T) {
		alerts := detect(t, append(reportedHistory(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 3000},
			usage.CostRecord{ProjectID: "proj-b", PeriodDate: today, ReportedCostMicro: 2000},
		))

		require.Len(t, alerts, 2)
		assert.Equal(t, AnomalyKindSpend, alerts[0].Kind)
		assert.Equal(t, "proj-a", alerts[0].TopContributor)
		assert.InDelta(t, 3.0, alerts[0].SpikeRatio, 1e-9)
		assert.Equal(t, AnomalyKindReportedCost, alerts[1].Kind)
		assert.Equal(t, "proj-b", alerts[1].TopContributor)
		assert.InDelta(t, 20.0, alerts[1].SpikeRatio, 1e-9)
	})

	t.Run("INS-070 USE-061 days with only reported cost are history for reported cost", func(t *testing.T) {
		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i), ReportedCostMicro: 100})
		}

		alerts := detect(t, append(records, usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ReportedCostMicro: 1000}))

		require.Len(t, alerts, 1)
		assert.Equal(t, AnomalyKindReportedCost, alerts[0].Kind)
		assert.Zero(t, alerts[0].Avg7dSpend)
	})

	t.Run("INS-073 USE-061 reported cost with no baseline raises no alert", func(t *testing.T) {
		assert.Empty(t, detect(t, append(history(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 1000, ReportedCostMicro: 90_000},
		)))
		assert.Empty(t, detect(t, append(reportedHistory(6),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ReportedCostMicro: 90_000},
		)))
	})

	t.Run("INS-073 USE-061 a day with only reported cost is not a day of history", func(t *testing.T) {
		assert.Empty(t, detect(t, append(history(6),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -7), ReportedCostMicro: 400},
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 50_000},
		)))
	})
}

func TestClassifySeverity(t *testing.T) {
	t.Run("INS-071 a ratio maps to warning, high, or critical", func(t *testing.T) {
		tests := []struct {
			ratio    float64
			expected AnomalySeverity
		}{
			{3.0, AnomalySeverityWarning},
			{4.9, AnomalySeverityWarning},
			{5.0, AnomalySeverityHigh},
			{9.9, AnomalySeverityHigh},
			{10.0, AnomalySeverityCritical},
			{15.0, AnomalySeverityCritical},
		}

		for _, tt := range tests {
			got := classifySeverity(tt.ratio)
			assert.Equal(t, tt.
				expected,
				got)
		}
	})
}

func TestAnomalyDetector_CustomThresholds_Warning(t *testing.T) {
	t.Run("INS-074 a custom warning threshold replaces the default", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 2500 (2.5x the average, above custom warning of 2.0).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 2500,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetectorWithConfig(store, AnomalyConfig{
			WarningThreshold:  2.0,
			CriticalThreshold: 10.0,
		})

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)
		assert.Equal(t, AnomalySeverityWarning,

			alerts[0].Severity)
		assert.InDelta(t, 2.5,
			alerts[0].SpikeRatio, 1e-9,
		)
	})
}

func TestAnomalyDetector_CustomThresholds_Critical(t *testing.T) {
	t.Run("INS-074 a custom critical threshold replaces the default", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 7000 (7x the average, at or above custom critical of 7.0).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 7000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetectorWithConfig(store, AnomalyConfig{
			WarningThreshold:  2.0,
			CriticalThreshold: 7.0,
		})

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)
		assert.Equal(t, AnomalySeverityCritical,

			alerts[0].Severity)
		assert.InDelta(t, 7.0,
			alerts[0].SpikeRatio, 1e-9,
		)
	})
}

func TestAnomalyDetector_CustomThresholds_BelowWarning(t *testing.T) {
	t.Run("INS-072 spend under a custom warning threshold raises no alert", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 1500 (1.5x the average, below custom warning of 2.0).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 1500,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetectorWithConfig(store, AnomalyConfig{
			WarningThreshold:  2.0,
			CriticalThreshold: 10.0,
		})

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Empty(t, alerts)
	})
}

func TestAnomalyDetector_CustomThresholds_HighAutoComputed(t *testing.T) {
	t.Run("INS-074 the high threshold is the midpoint of the custom thresholds", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 6000 (6x the average).
		// With warning=2.0 and critical=8.0, high threshold = (2.0+8.0)/2 = 5.0.
		// 6x >= 5.0 and < 8.0, so severity should be "high".
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 6000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetectorWithConfig(store, AnomalyConfig{
			WarningThreshold:  2.0,
			CriticalThreshold: 8.0,
		})

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)
		assert.Equal(t, AnomalySeverityHigh,

			alerts[0].Severity)
		assert.InDelta(t, 6.0,
			alerts[0].SpikeRatio, 1e-9,
		)
	})
}

func TestAnomalyDetector_DefaultConfig_BackwardsCompatible(t *testing.T) {
	t.Run("INS-070 the default config keeps the 3x, 5x, 10x multiples", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 5000 (5x the average).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 5000,
		})

		store := &mockAnomalyStore{usageRecords: records}

		// Using default config (3.0/10.0) via NewAnomalyDetectorWithConfig should
		// produce the same results as NewAnomalyDetector.
		detectorDefault := NewAnomalyDetector(store)
		detectorWithConfig := NewAnomalyDetectorWithConfig(store, DefaultAnomalyConfig())

		alertsDefault, err := detectorDefault.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)

		alertsWithConfig, err := detectorWithConfig.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alertsDefault,

			len(alertsWithConfig))
		require.Len(t, alertsDefault,

			1)
		assert.Equal(t, alertsWithConfig[0].
			Severity,

			alertsDefault[0].Severity,
		)
		assert.InDelta(t, alertsWithConfig[0].
			SpikeRatio,

			alertsDefault[0].SpikeRatio, 1e-9,
		)
	})
}

func TestAnomalyDetector_MixedComputeAndUsageSpendUsesComputeOnly(t *testing.T) {
	t.Run("INS-075 mixed compute and usage cost counts compute only", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-mixed",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 500,
				UsageCostMicro:   500,
			})
		}
		// Launch anomaly detection ignores usage cost: 3000 compute / 500 baseline = 6x.
		records = append(records, usage.CostRecord{
			OrgID:            "org-mixed",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 3000,
			UsageCostMicro:   2000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-mixed"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)
		assert.InDelta(t, 6.0,
			alerts[0].SpikeRatio, 1e-9,
		)
		assert.EqualValues(t, 3000,
			alerts[0].TodaySpend,
		)
		assert.EqualValues(t, 500,
			alerts[0].Avg7dSpend,
		)
	})
}

func TestAnomalyDetector_ExactWarningThreshold_Triggers(t *testing.T) {
	t.Run("INS-070 spend exactly at the warning multiple raises a warning", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: exactly 3000 = 3.0x avg (exactly at default warning threshold).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 3000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)
		assert.Equal(t, AnomalySeverityWarning,

			alerts[0].Severity)

		// spikeRatio == 3.0, threshold is 3.0. Condition is `<`, so 3.0 is NOT less
		// than 3.0, it should trigger.
	})
}

func TestAnomalyDetector_TopContributor_MultipleRecords(t *testing.T) {
	t.Run("INS-070 the top contributor is the project with the most spend today", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Two records today: proj-a with 2000, proj-b with 5000. proj-b is top.
		records = append(records,
			usage.CostRecord{OrgID: "org-1", ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 2000},
			usage.CostRecord{OrgID: "org-1", ProjectID: "proj-b", PeriodDate: today, ComputeCostMicro: 5000},
		)

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Len(t, alerts,
			1)
		assert.Equal(t, "proj-b",
			alerts[0].
				TopContributor,
		)
		assert.EqualValues(t, 7000,
			alerts[0].TodaySpend,
		)
	})
}

func TestAnomalyDetector_ZeroThresholds_NoAlerts(t *testing.T) {
	t.Run("INS-073 zero thresholds normalize to the defaults", func(t *testing.T) {
		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1000,
			})
		}
		// Today: 2000 (2x the average).
		// Zero thresholds normalize to defaults (3.0/10.0), so 2x should not trigger.
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 2000,
		})

		store := &mockAnomalyStore{usageRecords: records}
		detector := NewAnomalyDetectorWithConfig(store, AnomalyConfig{
			WarningThreshold:  0,
			CriticalThreshold: 0,
		})

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Empty(t, alerts)
	})
}
