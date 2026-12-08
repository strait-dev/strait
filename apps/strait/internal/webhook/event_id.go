package webhook

import (
	"strait/internal/domain"

	"github.com/google/uuid"
)

// eventIDHeader names the event a delivery announces. Every delivery of one
// event carries the same value: to another subscription, on a retry and on a
// replay.
const eventIDHeader = "X-Strait-Event-ID"

// publicEventID is the public form of the delivery's event id, or "" for a
// delivery that no event produced.
func publicEventID(d *domain.WebhookDelivery) string {
	if d.EventID == "" {
		return ""
	}
	id, err := uuid.Parse(d.EventID)
	if err != nil {
		return ""
	}
	public, err := domain.EncodeID(domain.IDPrefixOutboxEvent, id)
	if err != nil {
		return ""
	}
	return public
}
