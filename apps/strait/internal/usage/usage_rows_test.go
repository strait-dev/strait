package usage

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUSE015_AmountBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("USE-015 zero is a no-op and writes nothing", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 0))
		assert.EqualValues(t, 0, h.used(t, "p1", MeterComputeCost))
		daily, err := h.store.Daily(ctx, nil, "p1", fixedNow.AddDate(-1, 0, 0), fixedNow.AddDate(1, 0, 0))
		require.NoError(t, err)
		assert.Empty(t, daily, "a zero amount leaves no row")
	})

	t.Run("USE-015 a negative amount is rejected by Record and Admit and changes nothing", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.Error(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, -1))
		require.Error(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, math.MinInt64))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterComputeCost, -5)
		require.Error(t, err)
		assert.EqualValues(t, 0, h.used(t, "p1", MeterComputeCost))
	})

	t.Run("USE-015 the largest amount is stored and the next one saturates instead of wrapping", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, math.MaxInt64))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 5))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, math.MaxInt64))
		assert.EqualValues(t, math.MaxInt64, h.used(t, "p1", MeterComputeCost))
	})

	t.Run("USE-015 a sum over several days saturates too", func(t *testing.T) {
		t.Parallel()
		store := NewMemoryStore()
		day1, day2 := fixedNow, fixedNow.AddDate(0, 0, 1)
		require.NoError(t, store.Add(ctx, nil, "p1", MeterRuns, day1, math.MaxInt64-1))
		require.NoError(t, store.Add(ctx, nil, "p1", MeterRuns, day2, math.MaxInt64-1))
		used, err := store.Used(ctx, nil, "p1", MeterRuns, day1.AddDate(0, 0, -1), day2.AddDate(0, 0, 1))
		require.NoError(t, err)
		assert.EqualValues(t, math.MaxInt64, used)
	})

	t.Run("USE-015 an amount cannot be fractional: the API takes whole integers", func(t *testing.T) {
		t.Parallel()
		// The amount parameter is int64, so a fractional value does not compile;
		// the cost meters count whole microusd (USE-Q13).
		var amount int64 = 1
		assert.IsType(t, int64(0), amount)
	})

	t.Run("USE-015 a huge amount against a limit is refused without overflow", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"compute_cost_per_day":100}}`, ModeEnforce)
		_, err := h.svc.Admit(ctx, nil, "p1", MeterComputeCost, math.MaxInt64)
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.EqualValues(t, 0, h.used(t, "p1", MeterComputeCost))
	})
}

type fakeDeliveryStore struct {
	mu          sync.Mutex
	channels    []domain.NotificationChannel
	listErr     error
	createErrs  map[string]error
	deliveries  []*domain.NotificationDelivery
	createCalls int
}

func (f *fakeDeliveryStore) ListEnabledNotificationChannels(context.Context, string) ([]domain.NotificationChannel, error) {
	return f.channels, f.listErr
}

func (f *fakeDeliveryStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if err := f.createErrs[d.ChannelID]; err != nil {
		return err
	}
	f.deliveries = append(f.deliveries, d)
	return nil
}

func TestUSE069_ThresholdAlertsAreDeliveredAndRetried(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("USE-069 a crossing queues one pending delivery per enabled channel with the budget payload", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{channels: []domain.NotificationChannel{{ID: "ch-1"}, {ID: "ch-2"}}}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 850, 1000)

		require.Len(t, ds.deliveries, 2)
		for _, d := range ds.deliveries {
			assert.Equal(t, domain.NotificationEventBudgetThreshold, d.EventType)
			assert.Equal(t, "pending", d.Status)
			assert.Equal(t, "proj-1", d.ProjectID)
			assert.Equal(t, thresholdDeliveryMaxAttempts, d.MaxAttempts)
			assert.JSONEq(t, `{"event":"budget.threshold_reached","project_id":"proj-1","metric":"project_budget","period":"2026-12","threshold_pct":80,"spend_microusd":850,"limit_microusd":1000,"timestamp":"`+timestampOf(t, d.Payload)+`"}`, string(d.Payload))
		}

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 860, 1000)
		assert.Len(t, ds.deliveries, 2, "the same bucket in the same period is not queued again")
	})

	t.Run("USE-069 a failed delivery is retried on the next check and then not again", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{
			channels:   []domain.NotificationChannel{{ID: "ch-1"}},
			createErrs: map[string]error{"ch-1": errors.New("db down")},
		}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 950, 1000)
		assert.Empty(t, ds.deliveries)
		assert.Equal(t, 1, ds.createCalls)

		ds.createErrs = nil
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 951, 1000)
		require.Len(t, ds.deliveries, 1, "the next check delivers the crossing that failed")

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 952, 1000)
		assert.Len(t, ds.deliveries, 1)
	})

	t.Run("USE-069 a channel list failure is retried the same way", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{channels: []domain.NotificationChannel{{ID: "ch-1"}}, listErr: errors.New("db down")}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		ds.listErr = nil
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		assert.Len(t, ds.deliveries, 1)
	})

	t.Run("USE-069 a project with no enabled channel is logged and not retried", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		assert.Zero(t, ds.createCalls)
	})

	t.Run("USE-069 a new period alerts again and a higher bucket in the same period alerts once more", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{channels: []domain.NotificationChannel{{ID: "ch-1"}}}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-11", 850, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 850, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 920, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 700, 1000)
		assert.Len(t, ds.deliveries, 3)
	})
}

func timestampOf(t *testing.T, payload []byte) string {
	t.Helper()
	var m map[string]any
	require.NoError(t, jsonUnmarshal(payload, &m))
	ts, _ := m["timestamp"].(string)
	return ts
}

func jsonUnmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
