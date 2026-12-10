package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/insights"
)

// AnomalyMonitorStore defines the store operations needed by AnomalyMonitor.
type AnomalyMonitorStore interface {
	insights.Store
	ListProjectsByOrg(ctx context.Context, orgID string) ([]string, error)
	ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
}

// AnomalyCooldown manages per-org cooldown state for anomaly alerts.
type AnomalyCooldown interface {
	// InCooldown returns true if the org is within its cooldown window.
	InCooldown(ctx context.Context, orgID string) (bool, error)
	// SetCooldown marks the org as alerted, starting a cooldown window.
	SetCooldown(ctx context.Context, orgID string) error
}

// anomalyLookbackDays bounds which orgs the monitor checks: an org with no cost
// in the baseline window plus today cannot have a spike.
const anomalyLookbackDays = 8

// Advisory lock ID for the anomaly monitor (arbitrary unique constant).
const anomalyMonitorLockID int64 = 900_100_003

// AnomalyMonitor periodically runs anomaly detection and fires notifications.
type AnomalyMonitor struct {
	store          AnomalyMonitorStore
	cooldown       AnomalyCooldown
	advisoryLocker AdvisoryLocker
	interval       time.Duration
	logger         *slog.Logger
}

// NewAnomalyMonitor creates a new anomaly monitor.
func NewAnomalyMonitor(s AnomalyMonitorStore, interval time.Duration) *AnomalyMonitor {
	if interval <= 0 {
		interval = 15 * time.Minute
	}
	return &AnomalyMonitor{
		store:    s,
		cooldown: newMemoryAnomalyCooldown(4 * time.Hour),
		interval: interval,
		logger:   slog.Default(),
	}
}

// WithCooldown sets the cooldown provider for deduplicating alerts.
func (am *AnomalyMonitor) WithCooldown(c AnomalyCooldown) *AnomalyMonitor {
	if c != nil {
		am.cooldown = c
	}
	return am
}

// WithAdvisoryLocker enables distributed single-leader anomaly detection.
func (am *AnomalyMonitor) WithAdvisoryLocker(locker AdvisoryLocker) *AnomalyMonitor {
	am.advisoryLocker = locker
	return am
}

// Run starts the anomaly monitoring loop. Blocks until ctx is canceled.
func (am *AnomalyMonitor) Run(ctx context.Context) {
	ticker := time.NewTicker(am.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runSchedulerCycleCheckIn(ctx, am.interval, func() {
				am.check(ctx)
			})
		}
	}
}

func (am *AnomalyMonitor) check(ctx context.Context) {
	_, err := runWithOptionalAdvisoryLock(ctx, am.advisoryLocker, anomalyMonitorLockID, am.checkLocked)
	if err != nil {
		am.logger.Warn("anomaly monitor: advisory lock cycle failed", "error", err)
		return
	}
}

func (am *AnomalyMonitor) checkLocked(ctx context.Context) error {
	orgIDs, err := am.store.ListOrgIDsWithCost(ctx, time.Now().UTC().AddDate(0, 0, -anomalyLookbackDays))
	if err != nil {
		am.logger.Warn("anomaly monitor: failed to list orgs with cost", "error", err)
		return nil
	}

	if len(orgIDs) == 0 {
		return nil
	}

	for _, orgID := range orgIDs {
		// Check cooldowns before doing expensive anomaly detection.
		due := am.dueKinds(ctx, orgID)
		if len(due) == 0 {
			continue
		}

		// The config the API uses. A lookup failure keeps the defaults so a settings
		// outage does not silence detection.
		cfg, cfgErr := insights.NewService(am.store).ConfigFor(ctx, orgID)
		if cfgErr != nil {
			am.logger.Warn("anomaly monitor: failed to load anomaly config, using defaults",
				"org_id", orgID, "error", cfgErr)
		}

		detector := insights.NewAnomalyDetectorWithConfig(am.store, cfg)
		alerts, detectErr := detector.DetectAnomalies(ctx, []string{orgID})
		if detectErr != nil {
			am.logger.Warn("anomaly monitor: detection failed",
				"org_id", orgID, "error", detectErr)
			continue
		}

		for _, alert := range alerts {
			if !slices.Contains(due, alert.Kind) {
				continue
			}
			// Set cooldown after successful detection.
			if am.cooldown != nil {
				if cdErr := am.cooldown.SetCooldown(ctx, cooldownSubject(orgID, alert.Kind)); cdErr != nil {
					am.logger.Warn("anomaly monitor: failed to set cooldown",
						"org_id", orgID, "error", cdErr)
				}
			}
			am.sendAnomalyNotification(ctx, orgID, alert)
			am.logger.Warn("cost anomaly detected",
				"org_id", orgID,
				"kind", alert.Kind,
				"spike_ratio", alert.SpikeRatio,
				"severity", alert.Severity,
			)
		}
	}
	return nil
}

// dueKinds are the kinds of alert the organization is not in cooldown for. A kind whose
// cooldown cannot be read is left out, so that an alert is not repeated on every tick.
func (am *AnomalyMonitor) dueKinds(ctx context.Context, orgID string) []insights.AnomalyKind {
	var due []insights.AnomalyKind
	for _, kind := range insights.AnomalyKinds() {
		if am.cooldown != nil {
			cooled, err := am.cooldown.InCooldown(ctx, cooldownSubject(orgID, kind))
			if err != nil {
				am.logger.Warn("anomaly monitor: cooldown check failed", "org_id", orgID, "kind", kind, "error", err)
				continue
			}
			if cooled {
				continue
			}
		}
		due = append(due, kind)
	}
	return due
}

// cooldownSubject keeps the cooldowns of the kinds apart: runs decide what they report, so
// an alert about it must not silence one about spend.
func cooldownSubject(orgID string, kind insights.AnomalyKind) string {
	if kind == insights.AnomalyKindSpend {
		return orgID
	}
	return orgID + ":" + string(kind)
}

func (am *AnomalyMonitor) sendAnomalyNotification(ctx context.Context, orgID string, alert insights.AnomalyAlert) {
	// Get projects for this org to find notification channels.
	projectIDs, err := am.store.ListProjectsByOrg(ctx, orgID)
	if err != nil {
		am.logger.Warn("anomaly monitor: failed to list org projects",
			"org_id", orgID, "error", err)
		return
	}

	// Email only takes high and critical spikes; the other channels take every spike.
	isHighOrCritical := alert.Severity == insights.AnomalySeverityHigh || alert.Severity == insights.AnomalySeverityCritical

	// Bulk-fetch all channels for all projects in one query (eliminates N+1).
	channelsByProject, chErr := am.store.ListEnabledNotificationChannelsByProjectIDs(ctx, projectIDs)
	if chErr != nil {
		am.logger.Warn("anomaly monitor: failed to bulk-list notification channels",
			"org_id", orgID, "error", chErr)
		return
	}

	// Deduplicate channels across projects to prevent sending the same
	// notification to a channel that's enabled on multiple projects.
	seen := make(map[string]bool)
	for _, projectID := range projectIDs {
		for _, ch := range channelsByProject[projectID] {
			// A spend anomaly is of the whole project, which a channel pinned to
			// one environment does not hear of.
			if seen[ch.ID] || !ch.Receives("") {
				continue
			}
			seen[ch.ID] = true

			// Email channels only fire for high and critical spikes.
			if ch.ChannelType == domain.ChannelTypeEmail && !isHighOrCritical {
				continue
			}

			payload := projectScopedAnomalyPayload(projectID, alert)
			d := &domain.NotificationDelivery{
				ChannelID:   ch.ID,
				ProjectID:   projectID,
				EventType:   domain.NotificationEventCostAnomaly,
				Payload:     payload,
				Status:      "pending",
				MaxAttempts: 3,
			}
			if err := am.store.CreateNotificationDelivery(ctx, d); err != nil {
				am.logger.Warn("anomaly monitor: failed to create notification delivery",
					"channel_id", ch.ID, "project_id", projectID, "error", err)
			}
		}
	}
}

func projectScopedAnomalyPayload(projectID string, alert insights.AnomalyAlert) json.RawMessage {
	payload, _ := json.Marshal(map[string]any{
		"event":              domain.NotificationEventCostAnomaly,
		"kind":               alert.Kind,
		"project_id":         projectID,
		"severity":           alert.Severity,
		"is_top_contributor": projectID != "" && projectID == alert.TopContributor,
		"timestamp":          time.Now().UTC(),
	})
	return payload
}

type memoryAnomalyCooldown struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]time.Time
}

func newMemoryAnomalyCooldown(ttl time.Duration) *memoryAnomalyCooldown {
	if ttl <= 0 {
		ttl = 4 * time.Hour
	}
	return &memoryAnomalyCooldown{ttl: ttl, entries: make(map[string]time.Time)}
}

func (m *memoryAnomalyCooldown) InCooldown(_ context.Context, orgID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	expiresAt, ok := m.entries[orgID]
	if !ok {
		return false, nil
	}
	if time.Now().After(expiresAt) {
		delete(m.entries, orgID)
		return false, nil
	}
	return true, nil
}

func (m *memoryAnomalyCooldown) SetCooldown(_ context.Context, orgID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[orgID] = time.Now().Add(m.ttl)
	return nil
}

// RedisCooldown implements AnomalyCooldown using Redis SET with TTL.
type RedisCooldown struct {
	client RedisCooldownClient
	ttl    time.Duration
}

// ErrCooldownKeyMissing is what a RedisCooldownClient returns from Get when the
// key does not exist. It is the only Get error that means "not in cooldown".
var ErrCooldownKeyMissing = errors.New("anomaly cooldown key not found")

// RedisCooldownClient is the minimal Redis interface needed by RedisCooldown.
// Get returns ErrCooldownKeyMissing for an absent key.
type RedisCooldownClient interface {
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key string, value any, ttl time.Duration) error
}

// NewRedisCooldown creates a Redis-backed anomaly cooldown with the given TTL.
func NewRedisCooldown(client RedisCooldownClient, ttl time.Duration) *RedisCooldown {
	if ttl <= 0 {
		ttl = 4 * time.Hour
	}
	return &RedisCooldown{client: client, ttl: ttl}
}

func cooldownKey(orgID string) string {
	return fmt.Sprintf("strait:anomaly_cooldown:%s", orgID)
}

func (r *RedisCooldown) InCooldown(ctx context.Context, orgID string) (bool, error) {
	val, err := r.client.Get(ctx, cooldownKey(orgID))
	if err != nil {
		if errors.Is(err, ErrCooldownKeyMissing) {
			return false, nil
		}
		// Any other failure is a store failure: the monitor skips the org for
		// this tick instead of repeating an alert it cannot rule out.
		return false, fmt.Errorf("read anomaly cooldown: %w", err)
	}
	return val != "", nil
}

func (r *RedisCooldown) SetCooldown(ctx context.Context, orgID string) error {
	return r.client.Set(ctx, cooldownKey(orgID), "1", r.ttl)
}
