package webhook

import (
	"encoding/hex"
	"encoding/json"

	"strait/internal/domain"
)

const (
	dedupeKeyHeader = "X-Strait-Dedupe-Key"
	dedupeKeyPrefix = "dk_"
	dedupeKeyHexLen = 32

	// pipelineStatusPayloadType is the type of a pipeline subscription's payload.
	pipelineStatusPayloadType = "pipeline_status_change"
)

// dedupeKey names what a delivery announces, so a receiver can drop a second
// request about the same thing. Every delivery of one pipeline run reaching one
// state to one subscription has the same key, as does every delivery of one
// event wait, whichever instance wrote the row: during a rolling deploy two can.
// Any other delivery has its own, kept across its retries.
//
// It is a plain hash and not keyed with the signing secret, so that rotating the
// secret between two requests does not change it.
func dedupeKey(d *domain.WebhookDelivery) string {
	if d.EventTriggerID != "" {
		return hashDedupeKey("wait", d.EventTriggerID)
	}
	// A run's payload carries what its code returned, so only a delivery that is
	// not about a run is read for a pipeline change.
	if d.SubscriptionID != "" && d.RunID == "" {
		var change struct {
			Type          string `json:"type"`
			PipelineRunID string `json:"pipeline_run_id"`
			To            string `json:"to"`
		}
		if json.Unmarshal(d.Payload, &change) == nil && change.Type == pipelineStatusPayloadType &&
			change.PipelineRunID != "" && change.To != "" {
			return hashDedupeKey("pipeline", d.SubscriptionID, change.PipelineRunID, change.To)
		}
	}
	return hashDedupeKey("delivery", d.ID)
}

func hashDedupeKey(parts ...string) string {
	s := takeHMACScratch()
	h := s.hash
	h.Reset()
	for _, part := range parts {
		writeHashString(h, s, part)
		_, _ = h.Write(dedupeKeySeparator)
	}
	h.Sum(s.inner[:0])
	h.Reset()
	var out [len(dedupeKeyPrefix) + dedupeKeyHexLen]byte
	copy(out[:], dedupeKeyPrefix)
	hex.Encode(out[len(dedupeKeyPrefix):], s.inner[:dedupeKeyHexLen/2])
	hmacScratchPool.Put(s)
	return string(out[:])
}

var dedupeKeySeparator = []byte{0}
