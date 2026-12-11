package insights

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/usage"
)

type mockAnomalyStore struct {
	usageRecords []usage.CostRecord
}

func (m *mockAnomalyStore) GetOrgCostForPeriod(_ context.Context, _ string, _, _ time.Time) ([]usage.CostRecord, error) {
	return m.usageRecords, nil
}

func TestAnomalyDetector_DetectAnomalies_NoHistory(t *testing.T) {
	t.Parallel()

	t.Run("INS-073 no history returns no alert and no division by zero", func(t *testing.T) {
		t.Parallel()

		store := &mockAnomalyStore{}
		detector := NewAnomalyDetector(store)

		alerts, err := detector.DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t,
			err)
		require.Empty(t, alerts)
	})
}

func TestAnomalyDetector_DetectAnomalies_Spike(t *testing.T) {
	t.Parallel()

	t.Run("INS-070 spend over the warning multiple raises a warning that names the top contributor", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		// Create 7 days of history with spend of 1_000_000 per day.
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
				UsageCostMicro:   0,
			})
		}
		// Today: 5_000_000 (5x the average).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 5_000_000,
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
	t.Parallel()

	t.Run("INS-072 spend under the warning multiple raises no alert", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 2_000_000 (2x, below threshold).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 2_000_000,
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
	t.Parallel()

	t.Run("INS-075 usage cost is ignored, only compute cost counts", func(t *testing.T) {
		t.Parallel()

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
	t.Parallel()

	now := time.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	// history has days of priced spend, each day before today.
	history := func(days int) []usage.CostRecord {
		var records []usage.CostRecord
		for i := 1; i <= days; i++ {
			records = append(records, usage.CostRecord{ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i), ComputeCostMicro: 1_000_000})
		}
		return records
	}
	detect := func(t *testing.T, records []usage.CostRecord) []AnomalyAlert {
		t.Helper()
		alerts, err := NewAnomalyDetector(&mockAnomalyStore{usageRecords: records}).DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t, err)
		return alerts
	}

	//nolint:paralleltest,tparallel // the parent checks state after the subtests finish
	t.Run("INS-075 USE-061 an alert shows reported cost apart from the spend and the ratio", func(t *testing.T) {
		alerts := detect(t, append(history(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 5_000_000, ReportedCostMicro: 70_000_000},
			usage.CostRecord{ProjectID: "proj-b", PeriodDate: today, ReportedCostMicro: 1_000},
		))

		require.Len(t, alerts, 1)
		assert.Equal(t, AnomalyKindSpend, alerts[0].Kind)
		assert.Equal(t, int64(5_000_000), alerts[0].TodaySpend)
		assert.Equal(t, int64(70_001_000), alerts[0].ReportedCostMicro)
		assert.InDelta(t, 5.0, alerts[0].SpikeRatio, 1e-9)
		assert.Equal(t, "proj-a", alerts[0].TopContributor)
	})

	// reportedHistory has days on which runs reported 1_000_000 and spend was 1_000_000.
	reportedHistory := func(days int) []usage.CostRecord {
		records := history(days)
		for i := range records {
			records[i].ReportedCostMicro = 1_000_000
		}
		return records
	}

	t.Run("INS-070 USE-061 a spike in reported cost raises an alert of its own", func(t *testing.T) {
		t.Parallel()

		alerts := detect(t, append(reportedHistory(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 1_000_000},
			usage.CostRecord{ProjectID: "proj-b", PeriodDate: today, ReportedCostMicro: 5_000_000},
		))

		assert.Equal(t, []AnomalyAlert{{
			OrgID: "org-1", Kind: AnomalyKindReportedCost, SpikeRatio: 5, Severity: AnomalySeverityHigh,
			TopContributor: "proj-b", TodaySpend: 1_000_000, Avg7dSpend: 1_000_000,
			ReportedCostMicro: 5_000_000, Avg7dReportedCostMicro: 1_000_000,
		}}, alerts)
	})

	t.Run("INS-070 USE-061 spend and reported cost that both spike raise one alert each", func(t *testing.T) {
		t.Parallel()

		alerts := detect(t, append(reportedHistory(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 3_000_000},
			usage.CostRecord{ProjectID: "proj-b", PeriodDate: today, ReportedCostMicro: 20_000_000},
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
		t.Parallel()

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i), ReportedCostMicro: 100_000})
		}

		alerts := detect(t, append(records, usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ReportedCostMicro: 1_000_000}))

		require.Len(t, alerts, 1)
		assert.Equal(t, AnomalyKindReportedCost, alerts[0].Kind)
		assert.Zero(t, alerts[0].Avg7dSpend)
	})

	t.Run("INS-073 USE-061 reported cost with no baseline raises no alert", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, detect(t, append(history(7),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 1_000_000, ReportedCostMicro: 90_000_000},
		)))
		assert.Empty(t, detect(t, append(reportedHistory(6),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ReportedCostMicro: 90_000_000},
		)))
	})

	t.Run("INS-073 USE-061 a day with only reported cost is not a day of history", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, detect(t, append(history(6),
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -7), ReportedCostMicro: 400_000},
			usage.CostRecord{ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 50_000_000},
		)))
	})
}

func TestClassifySeverity(t *testing.T) {
	t.Parallel()

	t.Run("INS-071 a ratio maps to warning, high, or critical", func(t *testing.T) {
		t.Parallel()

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
			got := DefaultAnomalyConfig().Severity(tt.ratio)
			assert.Equal(t, tt.
				expected,
				got)
		}
	})
}

func TestAnomalyDetector_CustomThresholds_Warning(t *testing.T) {
	t.Parallel()

	t.Run("INS-074 a custom warning threshold replaces the default", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 2_500_000 (2.5x the average, above custom warning of 2.0).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 2_500_000,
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
	t.Parallel()

	t.Run("INS-074 a custom critical threshold replaces the default", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 7_000_000 (7x the average, at or above custom critical of 7.0).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 7_000_000,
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
	t.Parallel()

	t.Run("INS-072 spend under a custom warning threshold raises no alert", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 1_500_000 (1.5x the average, below custom warning of 2.0).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 1_500_000,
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
	t.Parallel()

	t.Run("INS-074 the high threshold is the midpoint of the custom thresholds", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 6_000_000 (6x the average).
		// With warning=2.0 and critical=8.0, high threshold = (2.0+8.0)/2 = 5.0.
		// 6x >= 5.0 and < 8.0, so severity should be "high".
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 6_000_000,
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
	t.Parallel()

	t.Run("INS-070 the default config keeps the 3x, 5x, 10x multiples", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 5_000_000 (5x the average).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 5_000_000,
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
	t.Parallel()

	t.Run("INS-075 mixed compute and usage cost counts compute only", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-mixed",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 500_000,
				UsageCostMicro:   500_000,
			})
		}
		// Launch anomaly detection ignores usage cost: 3_000_000 compute / 500_000 baseline = 6x.
		records = append(records, usage.CostRecord{
			OrgID:            "org-mixed",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 3_000_000,
			UsageCostMicro:   2_000_000,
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
		assert.EqualValues(t, 3_000_000,
			alerts[0].TodaySpend,
		)
		assert.EqualValues(t, 500_000,
			alerts[0].Avg7dSpend,
		)
	})
}

func TestAnomalyDetector_ExactWarningThreshold_Triggers(t *testing.T) {
	t.Parallel()

	t.Run("INS-070 spend exactly at the warning multiple raises a warning", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: exactly 3_000_000 = 3.0x avg (exactly at default warning threshold).
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 3_000_000,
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
	t.Parallel()

	t.Run("INS-070 the top contributor is the project with the most spend today", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Two records today: proj-a with 2_000_000, proj-b with 5_000_000. proj-b is top.
		records = append(records,
			usage.CostRecord{OrgID: "org-1", ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 2_000_000},
			usage.CostRecord{OrgID: "org-1", ProjectID: "proj-b", PeriodDate: today, ComputeCostMicro: 5_000_000},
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
		assert.EqualValues(t, 7_000_000,
			alerts[0].TodaySpend,
		)
	})
}

func TestAnomalyDetector_ZeroThresholds_NoAlerts(t *testing.T) {
	t.Parallel()

	t.Run("INS-073 zero thresholds normalize to the defaults", func(t *testing.T) {
		t.Parallel()

		today := time.Now().UTC()
		today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

		var records []usage.CostRecord
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				OrgID:            "org-1",
				ProjectID:        "proj-a",
				PeriodDate:       today.AddDate(0, 0, -i),
				ComputeCostMicro: 1_000_000,
			})
		}
		// Today: 2_000_000 (2x the average).
		// Zero thresholds normalize to defaults (3.0/10.0), so 2x should not trigger.
		records = append(records, usage.CostRecord{
			OrgID:            "org-1",
			ProjectID:        "proj-a",
			PeriodDate:       today,
			ComputeCostMicro: 2_000_000,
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

func TestAnomalyDetector_Floor(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	// spike is a week at a tenth of todayAmount, in spend and in reported cost.
	spike := func(todayAmount int64) []usage.CostRecord {
		records := []usage.CostRecord{{
			ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: todayAmount, ReportedCostMicro: todayAmount,
		}}
		for i := 1; i <= 7; i++ {
			records = append(records, usage.CostRecord{
				ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i),
				ComputeCostMicro: todayAmount / 10, ReportedCostMicro: todayAmount / 10,
			})
		}
		return records
	}
	kinds := func(t *testing.T, floor, todayAmount int64) []AnomalyKind {
		t.Helper()
		cfg := DefaultAnomalyConfig()
		cfg.MinAmountMicroUSD = floor
		alerts, err := NewAnomalyDetectorWithConfig(&mockAnomalyStore{usageRecords: spike(todayAmount)}, cfg).
			DetectAnomalies(context.Background(), []string{"org-1"})
		require.NoError(t, err)
		got := make([]AnomalyKind, 0, len(alerts))
		for _, alert := range alerts {
			got = append(got, alert.Kind)
		}
		return got
	}

	t.Run("INS-070 the default floor is one dollar in a day", func(t *testing.T) {
		t.Parallel()

		assert.EqualValues(t, 1_000_000, DefaultAnomalyConfig().MinAmountMicroUSD)
	})

	t.Run("INS-070 a spike under the floor raises no alert of either kind", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, kinds(t, DefaultAnomalyMinAmountMicroUSD, 999_990))
		assert.Empty(t, kinds(t, 50_000_000, 40_000_000))
	})

	t.Run("INS-070 a spike that reaches the floor raises both", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, AnomalyKinds(), kinds(t, DefaultAnomalyMinAmountMicroUSD, DefaultAnomalyMinAmountMicroUSD))
	})

	t.Run("INS-070 a floor of zero lets any spike through", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, AnomalyKinds(), kinds(t, 0, 100))
	})
}
