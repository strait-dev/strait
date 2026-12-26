package domain

import "time"

// DeliveryPause is the pause of every delivery to customers, for all projects.
type DeliveryPause struct {
	PausedAt time.Time
	PausedBy string
	Reason   string
}

// WebhookURLReview is whether a project reviews new webhook URLs, and what waits for an approval.
type WebhookURLReview struct {
	Enabled   bool
	EnabledAt time.Time
	EnabledBy string
	Waiting   []WaitingWebhookURL
}

// WaitingWebhookURL is a URL that nobody has approved, with the deliveries that wait for it.
type WaitingWebhookURL struct {
	// ID is a UUID made from the project and the URL, so it stays the same while the URL waits, and no row holds it.
	ID               string
	WebhookURL       string
	Deliveries       int64
	OldestAt         time.Time
	OldestDeliveryID string
}

// ApprovedWebhookURL is a URL that a project admin approved.
type ApprovedWebhookURL struct {
	ID         string
	WebhookURL string
	ApprovedAt time.Time
}
