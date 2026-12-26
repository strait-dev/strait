package events

import (
	"encoding/json"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// A job trigger that waits in a debounce window or a batch creates no run yet. The statement that buffers it writes
// store.TopicTriggerBuffered, and the relay writes the trigger's entry in the Record from it. No other sink is told. The run
// that comes of it has an entry of its own.

type triggerBufferedPayload struct {
	JobID string `json:"job_id"`
	// Debounced and Buffered say where the trigger waits: in the debounce window of its key, or in a batch.
	Debounced bool `json:"debounced"`
	Buffered  bool `json:"buffered"`
	// FireAt is when a debounced trigger is due, unless a newer one of its key replaces it.
	FireAt *time.Time      `json:"fire_at"`
	Asked  json.RawMessage `json:"asked"`
}

func decodeTriggerBuffered(event store.OutboxEvent) (triggerBufferedPayload, bool) {
	var trigger triggerBufferedPayload
	if event.ProjectID == nilUUID || json.Unmarshal(event.Payload, &trigger) != nil || trigger.JobID == "" {
		return triggerBufferedPayload{}, false
	}
	return trigger, true
}

func buildTriggerBuffered(e *batchEvent) error {
	asked, ok := readAsked(e.buffered.Asked, domain.RunKindJob)
	if !ok {
		// A trigger never goes unrecorded.
		asked = Asked{Action: domain.AuditActionJobTriggered, ActorID: runAuditActor, ActorType: "system"}
	}
	facts := map[string]any{"change": "buffered"}
	if e.buffered.Debounced {
		facts["debounced"] = true
	}
	if e.buffered.Buffered {
		facts["buffered"] = true
	}
	if e.buffered.FireAt != nil {
		facts["fire_at"] = e.buffered.FireAt.UTC().Format(time.RFC3339Nano)
	}
	entry, err := asked.entryOf(e.event, e.buffered.JobID, facts)
	if err != nil {
		return &sinkError{sink: sinkAudit, err: err}
	}
	e.entry = entry
	return nil
}
