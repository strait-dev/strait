package insights

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeSettingsStore struct {
	mockAnomalyStore
	thresholds map[string][2]float64
	getErr     error
	setErr     error
}

func (f *fakeSettingsStore) GetAnomalyThresholds(_ context.Context, orgID string) (float64, float64, bool, error) {
	if f.getErr != nil {
		return 0, 0, false, f.getErr
	}
	t, ok := f.thresholds[orgID]
	return t[0], t[1], ok, nil
}

func (f *fakeSettingsStore) SetAnomalyThresholds(_ context.Context, orgID string, warning, critical float64) error {
	if f.setErr != nil {
		return f.setErr
	}
	if f.thresholds == nil {
		f.thresholds = map[string][2]float64{}
	}
	f.thresholds[orgID] = [2]float64{warning, critical}
	return nil
}

func (f *fakeSettingsStore) ListOrgIDsWithCost(context.Context, time.Time) ([]string, error) {
	return nil, nil
}

func TestNewService_NilStoreReturnsNilService(t *testing.T) {
	t.Run("INS-074 a nil store yields a nil service", func(t *testing.T) {
		assert.Nil(t, NewService(nil))
	})
}

func TestService_ConfigFor(t *testing.T) {
	t.Run("INS-074 an org without a row gets the default thresholds", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{})

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Equal(t, DefaultAnomalyConfig(), cfg)
	})

	t.Run("INS-074 an org row replaces the warning and critical multiples", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{thresholds: map[string][2]float64{"org-1": {2, 4}}})

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.InDelta(t, 2.0, cfg.WarningThreshold, 1e-9)
		assert.InDelta(t, 4.0, cfg.CriticalThreshold, 1e-9)
		assert.InDelta(t, 3.0, cfg.highThreshold(), 1e-9, "high is recomputed as the midpoint")
	})

	t.Run("INS-074 another org keeps the defaults", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{thresholds: map[string][2]float64{"org-1": {2, 4}}})

		cfg, err := svc.ConfigFor(context.Background(), "org-2")
		require.NoError(t, err)
		assert.Equal(t, DefaultAnomalyConfig(), cfg)
	})

	t.Run("INS-074 a stored value of zero falls back to the default for that multiple", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{thresholds: map[string][2]float64{"org-1": {0, 6}}})

		cfg, err := svc.ConfigFor(context.Background(), "org-1")
		require.NoError(t, err)
		assert.InDelta(t, 3.0, cfg.WarningThreshold, 1e-9)
		assert.InDelta(t, 6.0, cfg.CriticalThreshold, 1e-9)
	})

	t.Run("a store failure is returned", func(t *testing.T) {
		boom := errors.New("boom")
		svc := NewService(&fakeSettingsStore{getErr: boom})

		_, err := svc.ConfigFor(context.Background(), "org-1")
		require.ErrorIs(t, err, boom)
	})
}

func TestService_SetAnomalyConfig(t *testing.T) {
	t.Run("INS-074 valid thresholds are stored and read back", func(t *testing.T) {
		store := &fakeSettingsStore{}
		svc := NewService(store)

		require.NoError(t, svc.SetAnomalyConfig(context.Background(), "org-1", 2, 8))

		got, err := svc.GetAnomalyConfig(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Equal(t, &AnomalyConfigResponse{WarningThreshold: 2, CriticalThreshold: 8}, got)
	})

	t.Run("INS-074 a warning at or below 1 is rejected and nothing is stored", func(t *testing.T) {
		store := &fakeSettingsStore{}
		svc := NewService(store)

		require.Error(t, svc.SetAnomalyConfig(context.Background(), "org-1", 1, 8))
		assert.Empty(t, store.thresholds)
	})

	t.Run("INS-074 a critical at or below the warning is rejected and nothing is stored", func(t *testing.T) {
		store := &fakeSettingsStore{}
		svc := NewService(store)

		require.Error(t, svc.SetAnomalyConfig(context.Background(), "org-1", 4, 4))
		assert.Empty(t, store.thresholds)
	})

	t.Run("a store failure is returned", func(t *testing.T) {
		boom := errors.New("boom")
		svc := NewService(&fakeSettingsStore{setErr: boom})

		require.ErrorIs(t, svc.SetAnomalyConfig(context.Background(), "org-1", 2, 8), boom)
	})
}

func TestService_DetectAnomalies(t *testing.T) {
	today := time.Now().UTC()
	today = time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)

	var records []usage.CostRecord
	for i := 1; i <= 7; i++ {
		records = append(records, usage.CostRecord{
			OrgID: "org-1", ProjectID: "proj-a", PeriodDate: today.AddDate(0, 0, -i), ComputeCostMicro: 1000,
		})
	}
	records = append(records, usage.CostRecord{
		OrgID: "org-1", ProjectID: "proj-a", PeriodDate: today, ComputeCostMicro: 2000,
	})

	t.Run("INS-074 a 2x spike is below the default warning and raises no alert", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{mockAnomalyStore: mockAnomalyStore{usageRecords: records}})

		alerts, err := svc.DetectAnomalies(context.Background(), "org-1")
		require.NoError(t, err)
		assert.Empty(t, alerts)
	})

	t.Run("INS-074 the same spike raises a warning under the org's lower threshold", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{
			mockAnomalyStore: mockAnomalyStore{usageRecords: records},
			thresholds:       map[string][2]float64{"org-1": {1.5, 4}},
		})

		alerts, err := svc.DetectAnomalies(context.Background(), "org-1")
		require.NoError(t, err)
		require.Len(t, alerts, 1)
		assert.Equal(t, AnomalySeverityWarning, alerts[0].Severity)
	})

	t.Run("a threshold read failure stops detection", func(t *testing.T) {
		svc := NewService(&fakeSettingsStore{getErr: errors.New("boom")})

		_, err := svc.DetectAnomalies(context.Background(), "org-1")
		require.Error(t, err)
	})
}
