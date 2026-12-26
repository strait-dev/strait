package insights

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/usage"
)

type fakeSettingsStore struct {
	mockAnomalyStore

	settings map[string]AnomalyConfig
	getErr   error
	setErr   error
}

func (f *fakeSettingsStore) GetAnomalySettings(_ context.Context, orgID string) (AnomalyConfig, bool, error) {
	if f.getErr != nil {
		return AnomalyConfig{}, false, f.getErr
	}
	cfg, ok := f.settings[orgID]
	return cfg, ok, nil
}

func (f *fakeSettingsStore) SetAnomalySettings(_ context.Context, orgID string, warning, critical float64, floor *int64) error {
	if f.setErr != nil {
		return f.setErr
	}
	if f.settings == nil {
		f.settings = map[string]AnomalyConfig{}
	}
	cfg, ok := f.settings[orgID]
	if !ok {
		cfg = DefaultAnomalyConfig()
	}
	cfg.WarningThreshold, cfg.CriticalThreshold = warning, critical
	if floor != nil {
		cfg.MinAmountMicroUSD = *floor
	}
	f.settings[orgID] = cfg
	return nil
}

func (f *fakeSettingsStore) ListOrgIDsWithCost(context.Context, time.Time) ([]string, error) {
	return nil, nil
}

func TestNewService_NilStoreReturnsNilService(t *testing.T) {
	t.Parallel()

	t.Run("INS-074 a nil store yields a nil service", func(t *testing.T) {
		t.Parallel()

		assert.Nil(t, NewService(nil))
	})
}

func TestService_ConfigFor(t *testing.T) {
	t.Parallel()

	t.Run("INS-074 an org without a row gets the default thresholds", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{})

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Equal(t, DefaultAnomalyConfig(), cfg)
	})

	t.Run("INS-074 an org row replaces the warning and critical multiples", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{settings: map[string]AnomalyConfig{"org-1": {WarningThreshold: 2, CriticalThreshold: 4}}})

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.InDelta(t, 2.0, cfg.WarningThreshold, 1e-9)
		assert.InDelta(t, 4.0, cfg.CriticalThreshold, 1e-9)
		assert.Equal(t, AnomalySeverityHigh, cfg.Severity(3), "high is the midpoint")
		assert.Equal(t, AnomalySeverityWarning, cfg.Severity(2.9))
	})

	t.Run("INS-074 another org keeps the defaults", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{settings: map[string]AnomalyConfig{"org-1": {WarningThreshold: 2, CriticalThreshold: 4}}})

		cfg, err := svc.ConfigFor(context.Background(), "org-2")
		require.NoError(t, err)
		assert.Equal(t, DefaultAnomalyConfig(), cfg)
	})

	t.Run("INS-074 a stored value of zero falls back to the default for that multiple", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{settings: map[string]AnomalyConfig{"org-1": {CriticalThreshold: 6}}})

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.InDelta(t, 3.0, cfg.WarningThreshold, 1e-9)
		assert.InDelta(t, 6.0, cfg.CriticalThreshold, 1e-9)
	})

	t.Run("a store failure is returned", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("boom")
		svc := NewService(&fakeSettingsStore{getErr: boom})

		_, err := svc.ConfigFor(context.Background(), "org-1")
		require.ErrorIs(t, err, boom)
	})
}

func TestService_SetAnomalyConfig(t *testing.T) {
	t.Parallel()

	t.Run("INS-074 valid thresholds are stored and read back", func(t *testing.T) {
		t.Parallel()

		store := &fakeSettingsStore{}
		svc := NewService(store)

		require.NoError(t, svc.SetAnomalyConfig(context.Background(), "org-1", 2, 8, nil))

		got, err := svc.GetAnomalyConfig(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Equal(t, &AnomalyConfigResponse{WarningThreshold: 2, CriticalThreshold: 8, MinAmountMicroUSD: 1_000_000}, got)
	})

	t.Run("INS-074 the floor is stored, kept when omitted, and can be zero", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{})
		floorAfter := func(floor *int64) int64 {
			require.NoError(t, svc.SetAnomalyConfig(context.Background(), "org-1", 2, 8, floor))
			got, err := svc.GetAnomalyConfig(context.Background(), "org-1")
			require.NoError(t, err)
			return got.MinAmountMicroUSD
		}

		assert.EqualValues(t, 25_000_000, floorAfter(new(int64(25_000_000))))
		assert.EqualValues(t, 25_000_000, floorAfter(nil))
		assert.Zero(t, floorAfter(new(int64(0))))
	})

	t.Run("INS-074 a floor outside its range is rejected and nothing is stored", func(t *testing.T) {
		t.Parallel()

		store := &fakeSettingsStore{}
		svc := NewService(store)

		for _, floor := range []int64{-1, MaxAnomalyMinAmountMicroUSD + 1} {
			require.Error(t, svc.SetAnomalyConfig(context.Background(), "org-1", 2, 8, new(floor)))
		}
		assert.Empty(t, store.settings)
	})

	t.Run("INS-071 setting only the floor leaves the default severity rule", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{})
		require.NoError(t, svc.SetAnomalyConfig(context.Background(), "org-1", 3, 10, new(int64(0))))

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Equal(t, AnomalySeverityHigh, cfg.Severity(5))
		assert.Equal(t, AnomalySeverityWarning, cfg.Severity(4.9))
	})

	t.Run("INS-074 a warning at or below 1 is rejected and nothing is stored", func(t *testing.T) {
		t.Parallel()

		store := &fakeSettingsStore{}
		svc := NewService(store)

		require.Error(t, svc.SetAnomalyConfig(context.Background(), "org-1", 1, 8, nil))
		assert.Empty(t, store.settings)
	})

	t.Run("INS-074 a critical at or below the warning is rejected and nothing is stored", func(t *testing.T) {
		t.Parallel()

		store := &fakeSettingsStore{}
		svc := NewService(store)

		require.Error(t, svc.SetAnomalyConfig(context.Background(), "org-1", 4, 4, nil))
		assert.Empty(t, store.settings)
	})

	t.Run("a store failure is returned", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("boom")
		svc := NewService(&fakeSettingsStore{setErr: boom})

		require.ErrorIs(t, svc.SetAnomalyConfig(context.Background(), "org-1", 2, 8, nil), boom)
	})
}

func TestService_DetectAnomalies(t *testing.T) {
	t.Parallel()

	today := time.Now().UTC()
	today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

	var records []usage.CostRecord
	for i := 1; i <= 7; i++ {
		records = append(records, usage.CostRecord{
			OrgID: "org-1", ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i), ComputeCostMicro: 1_000_000,
		})
	}
	records = append(records, usage.CostRecord{
		OrgID: "org-1", ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 2_000_000,
	})

	t.Run("INS-074 a 2x spike is below the default warning and raises no alert", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{usageRecords: records})

		alerts, err := svc.DetectAnomalies(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Empty(t, alerts)
	})

	t.Run("INS-074 the same spike raises a warning under the org's lower threshold", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{
			usageRecords: records,
			settings:     map[string]AnomalyConfig{"org-1": {WarningThreshold: 1.5, CriticalThreshold: 4}},
		})

		alerts, err := svc.DetectAnomalies(context.Background(), "org-1")
		require.NoError(t, err)
		require.Len(t, alerts, 1)
		assert.Equal(t, AnomalySeverityWarning, alerts[0].Severity)
	})

	t.Run("a threshold read failure stops detection", func(t *testing.T) {
		t.Parallel()

		svc := NewService(&fakeSettingsStore{getErr: errors.New("boom")})

		_, err := svc.DetectAnomalies(context.Background(), "org-1")
		require.Error(t, err)
	})
}
