package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/usage"
)

// mockAnomalyMonitorStore implements AnomalyMonitorStore with function callbacks
// for key methods and the org list, thresholds, and cost reads.
// anomalyOrgSub carries the per-org anomaly thresholds the tests configure.
type anomalyOrgSub struct {
	OrgID                    string
	AnomalyThresholdWarning  float64
	AnomalyThresholdCritical float64
	// MinAmountMicroUSD is nil for the default floor.
	MinAmountMicroUSD *int64
}

type mockAnomalyMonitorStore struct {
	deliveryMu sync.Mutex

	listOrgIDsWithCostFn              func(ctx context.Context) ([]string, error)
	getOrgSubscriptionFn              func(ctx context.Context, orgID string) (*anomalyOrgSub, error)
	getOrgUsageForPeriodFn            func(ctx context.Context, orgID string, from, to time.Time) ([]usage.CostRecord, error)
	listProjectsByOrgFn               func(ctx context.Context, orgID string) ([]string, error)
	listEnabledNotificationChannelsFn func(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	createNotificationDeliveryFn      func(ctx context.Context, d *domain.NotificationDelivery) error
}

// Key methods with callbacks.

func (m *mockAnomalyMonitorStore) ListOrgIDsWithCost(ctx context.Context, _ time.Time) ([]string, error) {
	if m.listOrgIDsWithCostFn != nil {
		return m.listOrgIDsWithCostFn(ctx)
	}
	return nil, nil
}

func (m *mockAnomalyMonitorStore) GetAnomalySettings(ctx context.Context, orgID string) (insights.AnomalyConfig, bool, error) {
	if m.getOrgSubscriptionFn == nil {
		return insights.AnomalyConfig{}, false, nil
	}
	sub, err := m.getOrgSubscriptionFn(ctx, orgID)
	if err != nil || sub == nil {
		return insights.AnomalyConfig{}, false, err
	}
	floor := insights.DefaultAnomalyMinAmountMicroUSD
	if sub.MinAmountMicroUSD != nil {
		floor = *sub.MinAmountMicroUSD
	}
	return insights.AnomalyConfig{
		WarningThreshold:  sub.AnomalyThresholdWarning,
		CriticalThreshold: sub.AnomalyThresholdCritical,
		MinAmountMicroUSD: floor,
	}, true, nil
}

func (m *mockAnomalyMonitorStore) SetAnomalySettings(context.Context, string, float64, float64, *int64) error {
	return nil
}

func (m *mockAnomalyMonitorStore) GetOrgCostForPeriod(ctx context.Context, orgID string, from, to time.Time) ([]usage.CostRecord, error) {
	if m.getOrgUsageForPeriodFn != nil {
		return m.getOrgUsageForPeriodFn(ctx, orgID, from, to)
	}
	return nil, nil
}

func (m *mockAnomalyMonitorStore) ListProjectsByOrg(ctx context.Context, orgID string) ([]string, error) {
	if m.listProjectsByOrgFn != nil {
		return m.listProjectsByOrgFn(ctx, orgID)
	}
	return nil, nil
}

func (m *mockAnomalyMonitorStore) ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error) {
	if m.listEnabledNotificationChannelsFn != nil {
		return m.listEnabledNotificationChannelsFn(ctx, projectID)
	}
	return nil, nil
}

func (m *mockAnomalyMonitorStore) ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
	result := make(map[string][]domain.NotificationChannel)
	for _, pid := range projectIDs {
		channels, err := m.ListEnabledNotificationChannels(ctx, pid)
		if err != nil {
			return nil, err
		}
		if len(channels) > 0 {
			result[pid] = channels
		}
	}
	return result, nil
}

func (m *mockAnomalyMonitorStore) CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error {
	m.deliveryMu.Lock()
	defer m.deliveryMu.Unlock()
	if m.createNotificationDeliveryFn != nil {
		return m.createNotificationDeliveryFn(ctx, d)
	}
	return nil
}

// mockCooldown implements AnomalyCooldown for testing.
type mockCooldown struct {
	cooled map[string]bool
}

func newMockCooldown() *mockCooldown {
	return &mockCooldown{cooled: make(map[string]bool)}
}

func (c *mockCooldown) InCooldown(_ context.Context, orgID string) (bool, error) {
	return c.cooled[orgID], nil
}

func (c *mockCooldown) SetCooldown(_ context.Context, orgID string) error {
	c.cooled[orgID] = true
	return nil
}

// Helpers.

// buildSpikeUsage creates 7 days of historical usage at baseSpend each plus
// today's usage at todaySpend. Each day has a single record for the given org
// and project.
func buildSpikeUsage(orgID, projectID string, baseSpend, todaySpend int64) []usage.CostRecord {
	now := time.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	records := make([]usage.CostRecord, 0, 8)
	for i := 7; i >= 1; i-- {
		records = append(records, usage.CostRecord{
			OrgID:            orgID,
			ProjectID:        projectID,
			PeriodDate:       today.AddDate(0, 0, -i),
			ComputeCostMicro: baseSpend,
		})
	}
	records = append(records, usage.CostRecord{
		OrgID:            orgID,
		ProjectID:        projectID,
		PeriodDate:       today,
		ComputeCostMicro: todaySpend,
	})
	return records
}

func defaultOrgSub(orgID string) *anomalyOrgSub {
	return &anomalyOrgSub{
		OrgID:                    orgID,
		AnomalyThresholdWarning:  3.0,
		AnomalyThresholdCritical: 10.0,
	}
}

// Tests.

func TestNewMemoryAnomalyCooldown_DefaultsNonPositiveTTL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ttl  time.Duration
		want time.Duration
	}{
		{
			name: "zero ttl",
			ttl:  0,
			want: 4 * time.Hour,
		},
		{
			name: "negative ttl",
			ttl:  -time.Second,
			want: 4 * time.Hour,
		},
		{
			name: "explicit ttl",
			ttl:  time.Minute,
			want: time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cooldown := newMemoryAnomalyCooldown(tt.ttl)
			require.Equal(t, tt.want, cooldown.ttl)
			require.NotNil(t, cooldown.entries)
		})
	}
}

func TestAnomalyMonitor_SpikeDetected_AlertFires(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil // 5x spike
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		1)
	assert.Equal(t, domain.
		NotificationEventCostAnomaly,

		deliveries[0].
			EventType)
}

func TestAnomalyMonitor_NoSpike_NoAlert(t *testing.T) {
	t.Parallel()

	deliveryCalled := false
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			// 1x ratio -- no spike
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 1_000_000), nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.False(t, deliveryCalled)
}

func TestAnomalyMonitor_Cooldown_SkipsRecentlyAlerted_INS076(t *testing.T) {
	t.Parallel()

	var deliveryCount int
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCount++
			return nil
		},
	}

	cd := newMockCooldown()
	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(cd)

	// First check fires alert and sets cooldown.
	am.check(context.Background())
	// Second check should skip because cooldown is active.
	am.check(context.Background())
	require.Equal(t, 1,
		deliveryCount)
}

func TestAnomalyMonitor_DefaultCooldownDeduplicatesTicks(t *testing.T) {
	t.Parallel()

	var deliveryCount int
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-default-cooldown"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-default-cooldown"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCount++
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	am.check(context.Background())
	require.Equal(t, 1,
		deliveryCount)
}

func TestAnomalyMonitor_Cooldown_AlertsAfter4Hours_INS077(t *testing.T) {
	t.Parallel()

	var deliveryCount int
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCount++
			return nil
		},
	}

	cd := newMockCooldown()
	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(cd)

	// First check fires alert.
	am.check(context.Background())

	// Simulate cooldown expiry by clearing it.
	cd.cooled = make(map[string]bool)

	// Second check should fire again after cooldown expires.
	am.check(context.Background())
	require.Equal(t, 2,
		deliveryCount)
}

func TestAnomalyMonitor_CooldownKey_PerOrg_INS078(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1", "org-2"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, orgID string) (*anomalyOrgSub, error) {
			return defaultOrgSub(orgID), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-"+orgID, 1_000_000, 5_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, orgID string) ([]string, error) {
			return []string{"proj-" + orgID}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-" + projectID, ProjectID: projectID}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	cd := newMockCooldown()
	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(cd)

	// First check: both orgs alert.
	am.check(context.Background())
	require.Len(t, deliveries,
		2)

	// Second check: both should be in cooldown.
	am.check(context.Background())
	require.Len(t, deliveries,
		2)

	// Clear cooldown for org-1 only.
	delete(cd.cooled, "org-1")

	// Third check: only org-1 should fire.
	am.check(context.Background())
	require.Len(t, deliveries,
		3)
}

func TestAnomalyMonitor_WarningAt3x(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			// Exactly 3x spike -- should trigger warning.
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 3_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		1)

	var payload map[string]any
	require.NoError(t,
		json.Unmarshal(deliveries[0].Payload,
			&payload,
		),
	)
	assert.Equal(t, string(insights.AnomalySeverityWarning), payload["severity"])
}

func TestAnomalyMonitor_ZeroAverage_Skipped(t *testing.T) {
	t.Parallel()

	deliveryCalled := false
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			// 7 days of zero spend + today has spend. avg7d = 0, so no ratio.
			return buildSpikeUsage(orgID, "proj-1", 0, 5_000_000), nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.False(t, deliveryCalled)
}

func TestAnomalyMonitor_NoHistorySkipped(t *testing.T) {
	t.Parallel()

	deliveryCalled := false
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, _ string, _, _ time.Time) ([]usage.CostRecord, error) {
			// Only today's data, no 7-day history.
			now := time.Now().UTC()
			today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
			return []usage.CostRecord{
				{OrgID: "org-1", ProjectID: "proj-1", PeriodDate: today, ComputeCostMicro: 5_000_000},
			}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.False(t, deliveryCalled)
}

func TestAnomalyMonitor_NoOrgsWithActivity_NoOp(t *testing.T) {
	t.Parallel()

	deliveryCalled := false
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return nil, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.False(t, deliveryCalled)
}

func TestAnomalyMonitor_StoreError_LogsContinues(t *testing.T) {
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return nil, errors.New("db down")
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	// Should not panic.
	am.check(context.Background())
}

func TestAnomalyMonitor_MultipleOrgs_IndependentAlerts(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1", "org-2"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, orgID string) (*anomalyOrgSub, error) {
			return defaultOrgSub(orgID), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			switch orgID {
			case "org-1":
				return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil // 5x spike
			case "org-2":
				return buildSpikeUsage(orgID, "proj-2", 1_000_000, 1_000_000), nil // no spike
			}
			return nil, nil
		},
		listProjectsByOrgFn: func(_ context.Context, orgID string) ([]string, error) {
			switch orgID {
			case "org-1":
				return []string{"proj-1"}, nil
			case "org-2":
				return []string{"proj-2"}, nil
			}
			return nil, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-" + projectID, ProjectID: projectID}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		1)
	assert.Equal(t, "proj-1",
		deliveries[0].ProjectID,
	)
}

func TestAnomalyMonitor_Run_StopsOnContextCancel_INS083(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	s := &mockAnomalyMonitorStore{}
	am := NewAnomalyMonitor(s, 10*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		am.Job().Run(ctx)
		close(done)
	})

	cancel()

	select {
	case <-done:
		// OK
	case <-time.After(2 * time.Second):
		require.Fail(t, "Run did not stop on context cancel")
	}
}

func TestAnomalyMonitor_Run_ChecksOnInterval(t *testing.T) {
	t.Parallel()

	checkCh := make(chan struct{}, 10)
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			select {
			case checkCh <- struct{}{}:
			default:
			}
			return nil, nil
		},
	}

	am := NewAnomalyMonitor(s, 20*time.Millisecond)

	go am.Job().Run(t.Context())

	deadline := time.After(2 * time.Second)
	for i := range 2 {
		select {
		case <-checkCh:
		case <-deadline:
			require.Failf(t, "test failure", "timed out waiting for check %d", i+1)
		}
	}
}

func TestAnomalyMonitor_NotificationDeliveryCreated(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		1)

	d := deliveries[0]
	assert.Equal(t, domain.
		NotificationEventCostAnomaly,

		d.EventType,
	)
	assert.Equal(t, "ch-1",
		d.ChannelID)
	assert.Equal(t, "proj-1",
		d.ProjectID,
	)
	assert.Equal(t, "pending",
		d.Status)
	assert.Equal(t, 3,
		d.MaxAttempts)

	// Verify payload contains expected fields.
	var payload map[string]any
	require.NoError(t,
		json.Unmarshal(d.
			Payload, &payload))
	assert.Equal(t, domain.
		NotificationEventCostAnomaly,

		payload["event"])
	assert.Equal(t, "proj-1",
		payload["project_id"])
	assert.NotNil(t, payload["severity"])

	for _, key := range []string{"org_id", "today_spend", "avg_7d_spend", "top_contributor", "spike_ratio"} {
		if _, ok := payload[key]; ok {
			require.Failf(t, "test failure",

				"project-scoped payload leaked org-wide field %q: %v", key, payload)
		}
	}
}

func TestAnomalyMonitor_CustomThresholds_Used(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return &anomalyOrgSub{
				OrgID:                    "org-1",
				AnomalyThresholdWarning:  2.0, // custom lower warning threshold
				AnomalyThresholdCritical: 10.0,
			}, nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			// 2.5x spike -- above custom 2.0 warning but below default 3.0
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 2_500_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		1)
}

func TestAnomalyMonitor_5xSpike_SendsEmail(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil // 5x spike = high severity
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-webhook", ProjectID: "proj-1", ChannelType: domain.ChannelTypeWebhook},
				{ID: "ch-email", ProjectID: "proj-1", ChannelType: domain.ChannelTypeEmail},
			}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		2)

	// At 5x (high severity): both webhook and email should fire.

	channelIDs := map[string]bool{}
	for _, d := range deliveries {
		channelIDs[d.ChannelID] = true
	}
	assert.False(t, !channelIDs["ch-webhook"] || !channelIDs["ch-email"])
}

func TestAnomalyMonitor_3xSpike_NoEmail(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 3_000_000), nil // 3x spike = warning severity
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-webhook", ProjectID: "proj-1", ChannelType: domain.ChannelTypeWebhook},
				{ID: "ch-email", ProjectID: "proj-1", ChannelType: domain.ChannelTypeEmail},
			}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.Len(t, deliveries,
		1)
	assert.Equal(t, "ch-webhook",
		deliveries[0].ChannelID,
	)

	// At 3x (warning severity): only webhook should fire, not email.
}

func TestAnomalyMonitor_WebhookPayload_RedactsOrgWideAnomalyData_INS082(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return append(
				buildSpikeUsage(orgID, "proj-main", 1_000_000, 5_000_000),
				buildSpikeUsage(orgID, "proj-other", 1_000_000, 2_000_000)...,
			), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-main", "proj-other"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-" + projectID, ProjectID: projectID, ChannelType: domain.ChannelTypeWebhook},
			}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
	require.NotEmpty(t,
		deliveries)

	for _, d := range deliveries {
		var payload map[string]any
		require.NoError(t,
			json.Unmarshal(d.
				Payload, &payload))
		require.Equal(t, d.
			ProjectID, payload["project_id"])

		for _, key := range []string{
			"org_id", "today_spend", "avg_7d_spend", "top_contributor", "spike_ratio",
			"reported_cost_microusd", "avg_7d_reported_cost_microusd",
		} {
			if _, ok := payload[key]; ok {
				require.Failf(t, "test failure",

					"project-scoped payload leaked org-wide field %q: %v", key, payload)
			}
		}
	}
}

// A reported cost spike is its own alert with its own cooldown, and the notification to a
// project holds no organization amounts. INS-070 USE-061.
func TestAnomalyMonitor_ReportedCostSpike(t *testing.T) {
	t.Parallel()

	var (
		deliveries []*domain.NotificationDelivery
		todaySpend int64 = 1_000_000
	)
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) { return []string{"org-1"}, nil },
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			records := buildSpikeUsage(orgID, "proj-1", 1_000_000, todaySpend)
			for i := range records {
				records[i].ReportedCostMicro = 100_000
			}
			records[len(records)-1].ReportedCostMicro = 5_000_000
			return records, nil
		},
		listProjectsByOrgFn: func(context.Context, string) ([]string, error) { return []string{"proj-1"}, nil },
		listEnabledNotificationChannelsFn: func(context.Context, string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1", ChannelType: domain.ChannelTypeWebhook}}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(newMockCooldown())
	kind := func(d *domain.NotificationDelivery) string {
		var payload map[string]any
		require.NoError(t, json.Unmarshal(d.Payload, &payload))
		assert.NotContains(t, payload, "reported_cost_microusd")
		assert.NotContains(t, payload, "today_spend")
		got, _ := payload["kind"].(string)
		return got
	}

	am.check(context.Background())
	am.check(context.Background())
	require.Len(t, deliveries, 1, "one alert until the cooldown ends")
	assert.Equal(t, "reported_cost", kind(deliveries[0]))

	todaySpend = 50_000_000
	am.check(context.Background())
	require.Len(t, deliveries, 2, "a reported cost alert does not silence a spend alert")
	assert.Equal(t, "spend", kind(deliveries[1]))
}

// An alert that no channel hears returns before the fan-out, which is also what
// lets nilaway see that the delivery list it indexes is never nil.
func TestAnomalyMonitor_NoChannels_WritesNoDelivery_TOOL180(t *testing.T) {
	t.Parallel()

	deliveryCalled := false
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return defaultOrgSub("org-1"), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-1", 1_000_000, 5_000_000), nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return nil, nil // no channels
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	// Should not panic when there are no channels.
	am.check(context.Background())
	require.False(t, deliveryCalled)
}

// The monitor must grade a spike and apply the floor exactly as the API does.
func TestAnomalyMonitor_SharesTheAPIConfig(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		sub   *anomalyOrgSub
		today int64
		want  insights.AnomalySeverity // empty for no alert
	}{
		"INS-071 high is 5x with the default thresholds": {
			today: 6_000_000, want: insights.AnomalySeverityHigh,
		},
		"INS-071 high is the midpoint of the org's own thresholds": {
			sub:   &anomalyOrgSub{AnomalyThresholdWarning: 2, AnomalyThresholdCritical: 20, MinAmountMicroUSD: new(int64(0))},
			today: 6_000_000, want: insights.AnomalySeverityWarning,
		},
		"INS-070 a spike under the default floor is silent": {
			today: 900_000,
		},
		"INS-070 a spike under the org's floor is silent": {
			sub:   &anomalyOrgSub{AnomalyThresholdWarning: 3, AnomalyThresholdCritical: 10, MinAmountMicroUSD: new(int64(7_000_000))},
			today: 6_000_000,
		},
		"INS-070 an org without a floor hears of a small spike": {
			sub:   &anomalyOrgSub{AnomalyThresholdWarning: 3, AnomalyThresholdCritical: 10, MinAmountMicroUSD: new(int64(0))},
			today: 600, want: insights.AnomalySeverityHigh,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var deliveries []*domain.NotificationDelivery
			s := &mockAnomalyMonitorStore{
				listOrgIDsWithCostFn: func(context.Context) ([]string, error) { return []string{"org-1"}, nil },
				getOrgSubscriptionFn: func(context.Context, string) (*anomalyOrgSub, error) { return tc.sub, nil },
				getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
					// A week at a sixth of today, so the spike is 6x.
					return buildSpikeUsage(orgID, "proj-1", tc.today/6, tc.today), nil
				},
				listProjectsByOrgFn: func(context.Context, string) ([]string, error) { return []string{"proj-1"}, nil },
				listEnabledNotificationChannelsFn: func(context.Context, string) ([]domain.NotificationChannel, error) {
					return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1", ChannelType: domain.ChannelTypeWebhook}}, nil
				},
				createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
					deliveries = append(deliveries, d)
					return nil
				},
			}
			NewAnomalyMonitor(s, time.Minute).WithCooldown(newMockCooldown()).check(context.Background())

			fromAPI, err := insights.NewService(s).DetectAnomalies(context.Background(), "org-1")
			require.NoError(t, err)
			if tc.want == "" {
				assert.Empty(t, deliveries)
				assert.Empty(t, fromAPI)
				return
			}
			require.Len(t, deliveries, 1)
			require.Len(t, fromAPI, 1)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(deliveries[0].Payload, &payload))
			assert.Equal(t, string(tc.want), payload["severity"])
			assert.Equal(t, tc.want, fromAPI[0].Severity)
		})
	}
}
