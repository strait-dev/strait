package webhook

import (
	"strait/internal/domain"
	"strait/internal/publicid"
)

// eventIDHeader names the event a delivery announces. Every delivery of one
// event carries the same value: to another subscription, on a retry and on a
// replay.
const eventIDHeader = "X-Strait-Event-ID"

// publicEventID is the public form of the delivery's event id, or "" for a
// delivery that no event produced.
func publicEventID(d *domain.WebhookDelivery) string {
	return domain.PublicEventID(d.EventID)
}

// publicDeliveryID is the delivery's id as a receiver gets it. The keys made from the id use the UUID.
func publicDeliveryID(d *domain.WebhookDelivery) string {
	return publicid.Encode(domain.IDPrefixWebhookDelivery, d.ID)
}
