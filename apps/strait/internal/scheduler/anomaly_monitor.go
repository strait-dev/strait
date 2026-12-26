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
	"strait/internal/fanout"
	"strait/internal/insights"
	"strait/internal/store"
)

// payloadEventKey names the event in the body of a notification the scheduler
// sends.
const payloadEventKey = "event"

// JobAnomalyStore is what the job part of the monitor reads and writes.
// *store.Queries is one.
type JobAnomalyStore interface {
	insights.JobWindowReader
	RecordJobAnomaly(ctx context.Context, scope store.ProjectScope, anomaly store.JobAnomaly) (bool, error)
}

var _ JobAnomalyStore = (*store.Queries)(nil)

var anomalyMonitorScope = store.NewSystemScope("anomaly_monitor")

// maxJobAlertsPerProject bounds what one pass tells a project about its jobs. An
// endpoint that fails can take every job of a project with it. The worst are told
// first and the rest by the next passes.
const maxJobAlertsPerProject = 10

// AnomalyMonitorStore defines the store operations needed by AnomalyMonitor.
type AnomalyMonitorStore interface {
	insights.Store
	ListProjectsByOrg(ctx context.Context, orgID string) ([]string, error)
	ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
}

// AnomalyCooldown keeps an alert from being repeated. Its subject is an
// organization and a kind of cost, or a job and a figure.
type AnomalyCooldown interface {
	// InCooldown returns true if the subject is within its cooldown window.
	InCooldown(ctx context.Context, subject string) (bool, error)
	// SetCooldown marks the subject as alerted, starting a cooldown window.
	SetCooldown(ctx context.Context, subject string) error
}

// anomalyLookbackDays bounds which orgs the monitor checks: an org with no cost
// in the baseline window plus today cannot have a spike.
const anomalyLookbackDays = 8

// AnomalyMonitor periodically runs anomaly detection and fires notifications.
type AnomalyMonitor struct {
	store          AnomalyMonitorStore
	jobs           JobAnomalyStore
	cooldown       AnomalyCooldown
	advisoryLocker AdvisoryLocker
	interval       time.Duration
	logger         *slog.Logger
}

const (
	defaultAnomalyInterval    = 15 * time.Minute
	defaultAnomalyCooldownTTL = 4 * time.Hour
)

// NewAnomalyMonitor creates a new anomaly monitor.
func NewAnomalyMonitor(s AnomalyMonitorStore, interval time.Duration) *AnomalyMonitor {
	if interval <= 0 {
		interval = defaultAnomalyInterval
	}
	return &AnomalyMonitor{
		store:    s,
		cooldown: newMemoryAnomalyCooldown(defaultAnomalyCooldownTTL),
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

// WithJobAlerts makes each pass also look at the duration and the failure rate of
// every busy job.
func (am *AnomalyMonitor) WithJobAlerts(jobs JobAnomalyStore) *AnomalyMonitor {
	am.jobs = jobs
	return am
}

// WithAdvisoryLocker enables distributed single-leader anomaly detection.
func (am *AnomalyMonitor) WithAdvisoryLocker(locker AdvisoryLocker) *AnomalyMonitor {
	am.advisoryLocker = locker
	return am
}

// Job looks for organizations whose cost, and jobs whose runs, are out of line.
func (am *AnomalyMonitor) Job() Job {
	return Job{
		Name: "anomaly_monitor", Long: true, Interval: am.interval, Logger: am.logger,
		LockID: anomalyMonitorLockID, Locker: am.advisoryLocker, Pass: am.checkLocked,
	}
}

func (am *AnomalyMonitor) check(ctx context.Context) {
	if err := am.Job().RunOnce(ctx); err != nil {
		am.logger.Warn("anomaly monitor: advisory lock cycle failed", "error", err)
	}
}

func (am *AnomalyMonitor) checkLocked(ctx context.Context) error {
	am.checkCosts(ctx)
	if am.jobs == nil {
		return nil
	}
	return am.checkJobs(ctx)
}

// checkJobs writes an event for each job whose runs are out of line. The relay
// tells the channels.
func (am *AnomalyMonitor) checkJobs(ctx context.Context) error {
	alerts, err := insights.DetectJobAnomalies(ctx, am.jobs, anomalyMonitorScope, time.Now())
	if err != nil {
		return err
	}
	told := make(map[string]int)
	for i := range alerts {
		alert := &alerts[i]
		if told[alert.ProjectID] >= maxJobAlertsPerProject {
			continue
		}
		sent, err := am.tellJobAlert(ctx, alert)
		if err != nil {
			am.logger.Warn("anomaly monitor: failed to tell of a job", "job_id", alert.JobID, "metric", alert.Metric, "error", err)
			continue
		}
		if sent {
			told[alert.ProjectID]++
		}
	}
	return nil
}

// tellJobAlert writes the alert unless its job was told of for the same figure
// during the cooldown. The cooldown starts once the event is written, so an alert
// that could not be is tried again by the next pass.
func (am *AnomalyMonitor) tellJobAlert(ctx context.Context, alert *insights.JobAlert) (bool, error) {
	subject := "job:" + alert.JobID + ":" + alert.Metric
	cooled, err := am.cooldown.InCooldown(ctx, subject)
	if err != nil || cooled {
		return false, err
	}
	scope, err := store.NewProjectScope(alert.ProjectID)
	if err != nil {
		return false, err
	}
	written, err := am.jobs.RecordJobAnomaly(ctx, scope, alert.JobAnomaly)
	if err != nil || !written {
		return false, err
	}
	am.logger.Warn("job anomaly detected",
		"job_id", alert.JobID, "metric", alert.Metric, "value", alert.Value, "average", alert.Average, "limit", alert.Limit)
	if err := am.cooldown.SetCooldown(ctx, subject); err != nil {
		am.logger.Warn("anomaly monitor: failed to set cooldown", "job_id", alert.JobID, "error", err)
	}
	return true, nil
}

// checkCosts sends the alerts of every organization with recent cost.
func (am *AnomalyMonitor) checkCosts(ctx context.Context) {
	orgIDs, err := am.store.ListOrgIDsWithCost(ctx, time.Now().UTC().AddDate(0, 0, -anomalyLookbackDays))
	if err != nil {
		am.logger.Warn("anomaly monitor: failed to list orgs with cost", "error", err)
		return
	}

	for _, orgID := range orgIDs {
		am.checkOrg(ctx, orgID)
	}
}

// checkOrg detects the organization's anomalies and sends those that are due.
func (am *AnomalyMonitor) checkOrg(ctx context.Context, orgID string) {
	// Check cooldowns before doing expensive anomaly detection.
	due := am.dueKinds(ctx, orgID)
	if len(due) == 0 {
		return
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
		return
	}

	for _, alert := range alerts {
		if !slices.Contains(due, alert.Kind) {
			continue
		}
		// Set cooldown after successful detection.
		am.startCooldown(ctx, orgID, alert.Kind)
		am.sendAnomalyNotification(ctx, orgID, alert)
		am.logger.Warn("cost anomaly detected",
			"org_id", orgID,
			"kind", alert.Kind,
			"spike_ratio", alert.SpikeRatio,
			"severity", alert.Severity,
		)
	}
}

func (am *AnomalyMonitor) startCooldown(ctx context.Context, orgID string, kind insights.AnomalyKind) {
	if am.cooldown == nil {
		return
	}
	if err := am.cooldown.SetCooldown(ctx, cooldownSubject(orgID, kind)); err != nil {
		am.logger.Warn("anomaly monitor: failed to set cooldown",
			"org_id", orgID, "error", err)
	}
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

	// Bulk-fetch all channels for all projects in one query (eliminates N+1).
	channelsByProject, chErr := am.store.ListEnabledNotificationChannelsByProjectIDs(ctx, projectIDs)
	if chErr != nil {
		am.logger.Warn("anomaly monitor: failed to bulk-list notification channels",
			"org_id", orgID, "error", chErr)
		return
	}

	deliveries := anomalyDeliveries(projectIDs, channelsByProject, alert)
	if len(deliveries) == 0 {
		return
	}
	for i, err := range fanout.Notifications(ctx, am.store, deliveries) {
		if err != nil {
			am.logger.Warn("anomaly monitor: failed to create notification delivery",
				"channel_id", deliveries[i].ChannelID, "project_id", deliveries[i].ProjectID, "error", err)
		}
	}
}

// anomalyDeliveries names each channel that hears of the alert once, under the
// first project that has it enabled.
func anomalyDeliveries(
	projectIDs []string,
	channelsByProject map[string][]domain.NotificationChannel,
	alert insights.AnomalyAlert,
) []domain.NotificationDelivery {
	// Email only takes high and critical spikes; the other channels take every spike.
	isHighOrCritical := alert.Severity == insights.AnomalySeverityHigh || alert.Severity == insights.AnomalySeverityCritical

	// Deduplicate channels across projects to prevent sending the same
	// notification to a channel that's enabled on multiple projects.
	seen := make(map[string]bool)
	var deliveries []domain.NotificationDelivery
	for _, projectID := range projectIDs {
		channels := channelsByProject[projectID]
		for i := range channels {
			ch := &channels[i]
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

			deliveries = append(deliveries, domain.NotificationDelivery{
				ChannelID: ch.ID,
				ProjectID: projectID,
				EventType: domain.NotificationEventCostAnomaly,
				Payload:   projectScopedAnomalyPayload(projectID, alert),
			})
		}
	}
	return deliveries
}

func projectScopedAnomalyPayload(projectID string, alert insights.AnomalyAlert) json.RawMessage {
	payload, _ := json.Marshal(map[string]any{ //nolint:errchkjson // strings, a bool and a time always encode
		payloadEventKey:      domain.NotificationEventCostAnomaly,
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
		ttl = defaultAnomalyCooldownTTL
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
		ttl = defaultAnomalyCooldownTTL
	}
	return &RedisCooldown{client: client, ttl: ttl}
}

func cooldownKey(orgID string) string {
	return "strait:anomaly_cooldown:" + orgID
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
