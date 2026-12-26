package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// EmailMessage is one plain-text email the notification worker asks an
// EmailClient to send.
type EmailMessage struct {
	To      []string
	From    string
	Subject string
	Text    string
	// IdempotencyKey is stable for one delivery and event type so a retried
	// delivery does not send twice.
	IdempotencyKey string
}

// EmailClient is the transport seam for the email channel. The server wires
// ResendClient when RESEND_API_KEY is set; without a transport the email
// channel cannot be created and no email sender is registered.
type EmailClient interface {
	Send(ctx context.Context, msg EmailMessage) error
}

// EmailSender renders a notification delivery as an EmailMessage and sends it
// through an EmailClient.
type EmailSender struct {
	client    EmailClient
	fromEmail string
}

var _ ChannelSender = (*EmailSender)(nil)

// NewEmailSender creates a new EmailSender. It returns an error if the email
// client is not configured.
func NewEmailSender(client EmailClient, fromEmail string) (*EmailSender, error) {
	if client == nil {
		return nil, errors.New("email client is required")
	}
	return NewEmailSenderWithClient(client, fromEmail), nil
}

// NewEmailSenderWithClient creates an EmailSender with a custom email client.
// Useful for testing.
func NewEmailSenderWithClient(client EmailClient, fromEmail string) *EmailSender {
	return &EmailSender{
		client:    client,
		fromEmail: fromEmail,
	}
}

type emailConfig struct {
	To string `json:"to"`
}

func (e *EmailSender) Send(ctx context.Context, channel *domain.NotificationChannel, delivery *domain.NotificationDelivery) error {
	if e == nil || e.client == nil {
		return errors.New("email sender is not configured")
	}
	if strings.TrimSpace(e.fromEmail) == "" {
		return errors.New("email from address is not configured: set RESEND_FROM_EMAIL")
	}
	var cfg emailConfig
	if err := json.Unmarshal(channel.Config, &cfg); err != nil {
		return fmt.Errorf("parse email config: %w", err)
	}
	if cfg.To == "" {
		return errors.New("email recipient address is empty")
	}

	if strings.ContainsAny(cfg.To, "\r\n") {
		return errors.New("email recipient address contains a line break")
	}

	msg := emailMessageForEvent([]string{cfg.To}, e.fromEmail, delivery.ID, delivery.EventType, publicid.Object(delivery.Payload))
	msg.Subject = singleLine(msg.Subject)
	if err := e.client.Send(ctx, msg); err != nil {
		return fmt.Errorf("send notification email: %w", err)
	}

	return nil
}

func emailMessageForEvent(to []string, from, deliveryID, eventType string, payload json.RawMessage) EmailMessage {
	msg := EmailMessage{
		To:             to,
		From:           from,
		IdempotencyKey: fmt.Sprintf("notification:%s:%s", deliveryID, eventType),
	}
	data, ok := payloadMap(payload)
	if !ok {
		return genericEmailMessage(msg, eventType, payload)
	}

	switch eventType {
	case domain.NotificationEventCostAnomaly:
		anomaly := "cost anomaly"
		if safeStr(data, "kind") == "reported_cost" {
			anomaly = "reported cost anomaly"
		}
		msg.Subject = fmt.Sprintf("%s%s detected (%s)", strings.ToUpper(anomaly[:1]), anomaly[1:], safeStr(data, "severity"))
		if _, orgWide := data["spike_ratio"]; !orgWide {
			// The anomaly monitor sends a project-scoped payload that holds no
			// organization-wide spend figures; render only what it carries.
			msg.Text = fmt.Sprintf(
				"A %s with %s severity was detected.\nProject: %s\nThis project is the top contributor: %t\n",
				anomaly,
				safeStr(data, "severity"),
				safeStr(data, "project_id"),
				data["is_top_contributor"] == true, //nolint:revive // the value is an any; only a bool true counts
			)
			return msg
		}
		msg.Text = fmt.Sprintf(
			"Spend is running at %.1fx the 7 day average.\nToday: %d micro-USD\n7 day average: %d micro-USD\nTop contributor: %s\nOrganization: %s\n",
			safeFloat(data, "spike_ratio"),
			int64(safeFloat(data, "today_spend")),
			int64(safeFloat(data, "avg_7d_spend")),
			safeStr(data, "top_contributor"),
			safeStr(data, "org_id"),
		)
		return msg
	case domain.NotificationEventJobAnomaly:
		return jobAnomalyEmail(msg, data)
	case domain.NotificationEventBudgetThreshold:
		msg.Subject = fmt.Sprintf("Budget threshold reached (%.0f%%)", safeFloat(data, "threshold_pct"))
		msg.Text = fmt.Sprintf(
			"Project %s reached %.0f%% of its budget.\nSpend this period: %d micro-USD\nLimit: %d micro-USD\n",
			safeStr(data, "project_id"),
			safeFloat(data, "threshold_pct"),
			int64(firstFloat(data, "spend_microusd", "daily_cost_microusd")),
			int64(safeFloat(data, "limit_microusd")),
		)
		return msg
	default:
		return genericEmailMessage(msg, eventType, payload)
	}
}

// jobAnomalyEmail fills msg with an alert about the runs of a job.
func jobAnomalyEmail(msg EmailMessage, data map[string]any) EmailMessage {
	figure, unit := "failure rate", ""
	if safeStr(data, "metric") == "p95_duration_secs" {
		figure, unit = "p95 duration", " seconds"
	}
	msg.Subject = "Job anomaly detected (" + figure + ")"
	msg.Text = fmt.Sprintf(
		"The %s of a job is over its usual range.\nProject: %s\nJob: %s\nLast hour: %.2f%s over %d runs\n7 day average: %.2f%s\nLimit: %.2f%s\n",
		figure,
		safeStr(data, "project_id"),
		safeStr(data, "job_id"),
		safeFloat(data, "value"), unit, int64(safeFloat(data, "runs")),
		safeFloat(data, "average"), unit,
		safeFloat(data, "limit"), unit,
	)
	return msg
}

func genericEmailMessage(msg EmailMessage, eventType string, payload json.RawMessage) EmailMessage {
	msg.Subject = "Strait notification: " + eventType
	msg.Text = fmt.Sprintf("Event: %s\n\n%s\n", eventType, boundedPayloadText(payload))
	return msg
}

// singleLine replaces every line break with a space. A subject is a header: a
// line break in it would start a new header such as Bcc.
func singleLine(s string) string {
	return strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ", "\u2028", " ", "\u2029", " ").Replace(s)
}

func payloadMap(payload json.RawMessage) (map[string]any, bool) {
	var data map[string]any
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, false
	}
	return data, true
}

func safeStr(data map[string]any, key string) string {
	v, ok := data[key]
	if !ok {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return fmt.Sprintf("%v", v)
	}
	return s
}

func safeFloat(data map[string]any, key string) float64 {
	v, ok := data[key]
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	default:
		return 0
	}
}

// firstFloat returns the first of keys that is present in data.
func firstFloat(data map[string]any, keys ...string) float64 {
	for _, k := range keys {
		if _, ok := data[k]; ok {
			return safeFloat(data, k)
		}
	}
	return 0
}
