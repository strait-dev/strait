package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// anomalyRowStore returns a store with one org that spikes by the given ratio
// over the 7 day baseline, one project, and the given channels. Every created
// delivery is appended to the returned slice through the returned lock.
func anomalyRowStore(orgIDs []string, ratio int64, channels []domain.NotificationChannel) (*mockAnomalyMonitorStore, *[]*domain.NotificationDelivery, *sync.Mutex) {
	var mu sync.Mutex
	var deliveries []*domain.NotificationDelivery
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) { return orgIDs, nil },
		getOrgSubscriptionFn: func(_ context.Context, orgID string) (*anomalyOrgSub, error) {
			return defaultOrgSub(orgID), nil
		},
		getOrgUsageForPeriodFn: func(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostRecord, error) {
			return buildSpikeUsage(orgID, "proj-"+orgID, 1_000_000, 1_000_000*ratio), nil
		},
		listProjectsByOrgFn: func(_ context.Context, orgID string) ([]string, error) {
			return []string{"proj-" + orgID}, nil
		},
		listEnabledNotificationChannelsFn: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return channels, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			mu.Lock()
			defer mu.Unlock()
			deliveries = append(deliveries, d)
			return nil
		},
	}
	return s, &deliveries, &mu
}

func channelIDs(deliveries []*domain.NotificationDelivery) map[string]bool {
	ids := map[string]bool{}
	for _, d := range deliveries {
		ids[d.ChannelID] = true
	}
	return ids
}

func TestINS071_EmailOnlyForHighAndCriticalSpikes(t *testing.T) {
	t.Parallel()

	channels := []domain.NotificationChannel{
		{ID: "ch-email", ChannelType: domain.ChannelTypeEmail},
		{ID: "ch-webhook", ChannelType: domain.ChannelTypeWebhook},
	}
	for _, tc := range []struct {
		name      string
		ratio     int64
		wantEmail bool
	}{
		{name: "INS-071 a 3x spike is a warning and sends no email", ratio: 3, wantEmail: false},
		{name: "INS-071 a 5x spike is high and sends an email", ratio: 5, wantEmail: true},
		{name: "INS-071 a 10x spike is critical and sends an email", ratio: 10, wantEmail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, deliveries, mu := anomalyRowStore([]string{"org-1"}, tc.ratio, channels)
			NewAnomalyMonitor(s, time.Minute).check(context.Background())

			mu.Lock()
			defer mu.Unlock()
			ids := channelIDs(*deliveries)
			assert.True(t, ids["ch-webhook"], "non-email channels always get the alert")
			assert.Equal(t, tc.wantEmail, ids["ch-email"])
			for _, d := range *deliveries {
				assert.Equal(t, domain.NotificationEventCostAnomaly, d.EventType)
				assert.Equal(t, "pending", d.Status)
			}
		})
	}
}

func TestINS079_CooldownStoreErrorSkipsOrgAndLogsWarning(t *testing.T) {
	t.Parallel()

	t.Run("INS-079 a cooldown read error skips that org for the tick and the others still alert", func(t *testing.T) {
		t.Parallel()
		s, deliveries, mu := anomalyRowStore([]string{"org-bad", "org-ok"}, 5, []domain.NotificationChannel{
			{ID: "ch-webhook", ChannelType: domain.ChannelTypeWebhook},
		})
		var logs bytes.Buffer
		am := NewAnomalyMonitor(s, time.Minute).WithCooldown(&failingCooldown{failFor: "org-bad"})
		am.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

		require.NotPanics(t, func() { am.check(context.Background()) })

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, *deliveries, 1)
		assert.Equal(t, "proj-org-ok", (*deliveries)[0].ProjectID)
		assert.Contains(t, logs.String(), "cooldown check failed")
		assert.Contains(t, logs.String(), "org-bad")
	})

	t.Run("INS-079 a redis read failure is an error and a missing key is not", func(t *testing.T) {
		t.Parallel()
		rc := NewRedisCooldown(&advMockRedisClient{
			getFn: func(context.Context, string) (string, error) { return "", errors.New("connection refused") },
		}, time.Hour)
		_, err := rc.InCooldown(context.Background(), "org-1")
		require.Error(t, err)

		rc = NewRedisCooldown(&advMockRedisClient{
			getFn: func(context.Context, string) (string, error) { return "", ErrCooldownKeyMissing },
		}, time.Hour)
		cooled, err := rc.InCooldown(context.Background(), "org-1")
		require.NoError(t, err)
		assert.False(t, cooled)
	})
}

type failingCooldown struct {
	failFor string
}

func (c *failingCooldown) InCooldown(_ context.Context, orgID string) (bool, error) {
	if orgID == c.failFor {
		return false, errors.New("cooldown store down")
	}
	return false, nil
}

func (c *failingCooldown) SetCooldown(context.Context, string) error { return nil }

// sharedRedis is an in-memory stand-in for one Redis that several monitors
// share, the way two nodes share the real one.
type sharedRedis struct {
	mu   sync.Mutex
	keys map[string]string
}

func (r *sharedRedis) Get(_ context.Context, key string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.keys[key]
	if !ok {
		return "", ErrCooldownKeyMissing
	}
	return v, nil
}

func (r *sharedRedis) Set(_ context.Context, key string, value any, _ time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys[key], _ = value.(string)
	return nil
}

func TestINS080_CooldownSharedAcrossNodesAndRestarts(t *testing.T) {
	t.Parallel()

	t.Run("INS-080 a second node and a restarted node do not repeat the alert", func(t *testing.T) {
		t.Parallel()
		redis := &sharedRedis{keys: map[string]string{}}
		channels := []domain.NotificationChannel{{ID: "ch-webhook", ChannelType: domain.ChannelTypeWebhook}}

		s1, deliveries1, mu1 := anomalyRowStore([]string{"org-1"}, 5, channels)
		node1 := NewAnomalyMonitor(s1, time.Minute).WithCooldown(NewRedisCooldown(redis, time.Hour))
		node1.check(context.Background())

		s2, deliveries2, mu2 := anomalyRowStore([]string{"org-1"}, 5, channels)
		node2 := NewAnomalyMonitor(s2, time.Minute).WithCooldown(NewRedisCooldown(redis, time.Hour))
		node2.check(context.Background())

		// A restart builds a new monitor with empty memory and the same Redis.
		s3, deliveries3, mu3 := anomalyRowStore([]string{"org-1"}, 5, channels)
		restarted := NewAnomalyMonitor(s3, time.Minute).WithCooldown(NewRedisCooldown(redis, time.Hour))
		restarted.check(context.Background())

		mu1.Lock()
		mu2.Lock()
		mu3.Lock()
		defer mu1.Unlock()
		defer mu2.Unlock()
		defer mu3.Unlock()
		assert.Len(t, *deliveries1, 1, "the first node alerts")
		assert.Empty(t, *deliveries2, "the second node sees the shared cooldown")
		assert.Empty(t, *deliveries3, "a restarted node sees the shared cooldown")
	})

	t.Run("INS-080 the in-memory cooldown is per process", func(t *testing.T) {
		t.Parallel()
		channels := []domain.NotificationChannel{{ID: "ch-webhook", ChannelType: domain.ChannelTypeWebhook}}
		s, deliveries, mu := anomalyRowStore([]string{"org-1"}, 5, channels)
		am := NewAnomalyMonitor(s, time.Minute)
		am.check(context.Background())
		am.check(context.Background())

		mu.Lock()
		defer mu.Unlock()
		assert.Len(t, *deliveries, 1, "one process alerts once inside the cooldown window")
	})
}

func TestINS081_AlertDeliveryToChannels(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		channels []domain.NotificationChannel
		want     []string
	}{
		{
			name: "INS-081 every enabled channel type gets one delivery for a high spike",
			channels: []domain.NotificationChannel{
				{ID: "ch-email", ChannelType: domain.ChannelTypeEmail},
				{ID: "ch-slack", ChannelType: domain.ChannelTypeSlack},
				{ID: "ch-webhook", ChannelType: domain.ChannelTypeWebhook},
			},
			want: []string{"ch-email", "ch-slack", "ch-webhook"},
		},
		{
			name:     "INS-081 with no channel the alert is logged and no delivery is created",
			channels: nil,
			want:     nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, deliveries, mu := anomalyRowStore([]string{"org-1"}, 5, tc.channels)
			var logs bytes.Buffer
			am := NewAnomalyMonitor(s, time.Minute)
			am.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			am.check(context.Background())

			mu.Lock()
			defer mu.Unlock()
			got := channelIDs(*deliveries)
			require.Len(t, got, len(tc.want))
			for _, id := range tc.want {
				assert.True(t, got[id], id)
			}
			assert.Contains(t, logs.String(), "cost anomaly detected", "the alert is always logged")
			for _, d := range *deliveries {
				assert.Equal(t, 3, d.MaxAttempts)
				var payload map[string]any
				require.NoError(t, json.Unmarshal(d.Payload, &payload))
				assert.Equal(t, "proj-org-1", payload["project_id"])
				assert.Equal(t, "high", payload["severity"])
			}
		})
	}
}
