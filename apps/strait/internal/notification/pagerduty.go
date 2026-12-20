package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"

	"github.com/leonardomso/tick/guard"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid"
	"strait/internal/store"
)

// pagerDutyEventsURL is the Events API v2 of PagerDuty. A channel cannot name
// another address, so its routing key goes nowhere else.
const pagerDutyEventsURL = "https://events.pagerduty.com/v2/enqueue"

// The four severities PagerDuty takes.
const (
	pagerDutyCritical = "critical"
	pagerDutyError    = "error"
	pagerDutyWarning  = "warning"
	pagerDutyInfo     = "info"
)

// PagerDutySender sends each notification as one alert of the Events API v2. The
// routing key is a secret: it goes into the request body and into no error, log
// line or span.
type PagerDutySender struct {
	client      *http.Client
	retryPolicy guard.RetryPolicy
	endpoint    string
}

var _ ChannelSender = (*PagerDutySender)(nil)

// NewPagerDutySender creates a PagerDutySender. A nil client is replaced by one
// that dials only what destinations allows. retryPolicy is for one Send, and its
// zero value sends once.
func NewPagerDutySender(client *http.Client, destinations httputil.Guard, retryPolicy guard.RetryPolicy) *PagerDutySender {
	own := *incomingWebhookClient(client, destinations)
	// The routing key is in the body, which a 307 or a 308 would repeat to another host.
	own.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	return &PagerDutySender{client: &own, retryPolicy: retryPolicy, endpoint: pagerDutyEventsURL}
}

type pagerDutyConfig struct {
	RoutingKey string `json:"routing_key"`
}

var pagerDutyRoutingKey = regexp.MustCompile(`^[A-Za-z0-9]{32}$`)

// ValidatePagerDutyConfig reports what is wrong with the config of a PagerDuty
// channel. Its errors never repeat a value of the config.
func ValidatePagerDutyConfig(config json.RawMessage) error {
	_, err := parsePagerDutyConfig(config)
	return err
}

func parsePagerDutyConfig(config json.RawMessage) (pagerDutyConfig, error) {
	var cfg pagerDutyConfig
	if err := json.Unmarshal(config, &cfg); err != nil {
		return pagerDutyConfig{}, errors.New("invalid config JSON: routing_key must be a string in an object")
	}
	if cfg.RoutingKey == "" {
		return pagerDutyConfig{}, errors.New("routing_key is required in config")
	}
	if !pagerDutyRoutingKey.MatchString(cfg.RoutingKey) {
		return pagerDutyConfig{}, errors.New("routing_key must be the 32 letters and digits of an Events API v2 integration key")
	}
	return cfg, nil
}

type pagerDutyEvent struct {
	RoutingKey  string                `json:"routing_key"`
	EventAction string                `json:"event_action"`
	DedupKey    string                `json:"dedup_key"`
	Client      string                `json:"client"`
	Payload     pagerDutyEventPayload `json:"payload"`
}

type pagerDutyEventPayload struct {
	Summary       string                 `json:"summary"`
	Source        string                 `json:"source"`
	Severity      string                 `json:"severity"`
	Class         string                 `json:"class"`
	CustomDetails pagerDutyCustomDetails `json:"custom_details"`
}

type pagerDutyCustomDetails struct {
	Event string `json:"event"`
}

// Send implements ChannelSender.
func (p *PagerDutySender) Send(ctx context.Context, channel *domain.NotificationChannel, delivery *domain.NotificationDelivery) error {
	cfg, err := parsePagerDutyConfig(channel.Config)
	if err != nil {
		return fmt.Errorf("pagerduty config: %w", err)
	}
	body, err := marshalPagerDutyEvent(cfg.RoutingKey, delivery)
	if err != nil {
		return fmt.Errorf("marshal pagerduty event: %w", err)
	}
	return sendWithRetries(ctx, p.retryPolicy, "pagerduty", func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("create pagerduty request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		store.SetTraceHeaders(ctx, req.Header)
		return postOnce(p.client, req, "pagerduty")
	})
}

func marshalPagerDutyEvent(routingKey string, delivery *domain.NotificationDelivery) ([]byte, error) {
	payload := publicid.Object(delivery.Payload)
	data, _ := payloadMap(payload)
	return json.Marshal(pagerDutyEvent{
		RoutingKey:  routingKey,
		EventAction: "trigger",
		// Delivery is at least once: PagerDuty adds a repeat with this key to the open alert.
		DedupKey: publicid.Encode(domain.IDPrefixNotificationDelivery, delivery.ID),
		Client:   "Strait",
		Payload: pagerDutyEventPayload{
			Summary:       pagerDutySummary(delivery.EventType, data),
			Source:        "strait",
			Severity:      pagerDutySeverity(delivery.EventType, data),
			Class:         delivery.EventType,
			CustomDetails: pagerDutyCustomDetails{Event: boundedPayloadText(payload)},
		},
	})
}

// pagerDutySummary is the title of the alert: the event and what it is about.
func pagerDutySummary(eventType string, data map[string]any) string {
	for _, key := range []string{"run_id", "approval_id", "project_id"} {
		if id := safeStr(data, key); id != "" {
			return cutText("Strait "+eventType+": "+id, maxPagerDutySummaryBytes)
		}
	}
	return cutText("Strait "+eventType, maxPagerDutySummaryBytes)
}

// maxPagerDutySummaryBytes leaves room for the truncation marker under the 1,024
// characters PagerDuty takes.
const maxPagerDutySummaryBytes = 1000

func pagerDutySeverity(eventType string, data map[string]any) string {
	switch eventType {
	case domain.NotificationEventCostAnomaly:
		switch safeStr(data, "severity") {
		case "critical":
			return pagerDutyCritical
		case "high":
			return pagerDutyError
		default:
			return pagerDutyWarning
		}
	case domain.NotificationEventBudgetThreshold, domain.NotificationEventApprovalExpired:
		return pagerDutyWarning
	case domain.NotificationEventApprovalRequested, domain.NotificationEventApprovalReminder, domain.NotificationEventApprovalCompleted,
		domain.WebhookEventApprovalEscalated,
		domain.RunEventType(domain.RunStateCompleted), domain.RunEventType(domain.RunStateCanceled):
		return pagerDutyInfo
	default:
		return pagerDutyError
	}
}
