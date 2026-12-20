package domain

// TriggerRejectedTopic is the outbox topic of a trigger that started no run and
// will not be tried again.
const TriggerRejectedTopic = "trigger.rejected"

// Aggregate types of the trigger.rejected events of schedules and debounces.
// Event dispatch publishes its own under the event that was sent.
const (
	AggregateScheduleFire    = "schedule_fire"
	AggregateDebounceTrigger = "debounce_trigger"
)

// Target types a trigger.rejected event names. Job and pipeline are spelled as event subscriptions
// spell them, and all three as schedules do.
const (
	RejectedTargetJob      = "job"
	RejectedTargetPipeline = "pipeline"
	RejectedTargetWorkflow = "workflow"
)

// Reasons for dropping a trigger that no refusal error stands for.
const (
	// RejectedOverlapSkip is a schedule that skips its time while a run is
	// active.
	RejectedOverlapSkip = "overlap_skip"
	// RejectedExpired is a buffered trigger still not started long after it was
	// due.
	RejectedExpired = "expired"
	// RejectedRefused is a refusal with no more specific name.
	RejectedRefused = "refused"
)

// TriggerRejection is the payload of the trigger.rejected event of a schedule
// fire or a debounce trigger. Exactly one of FireKey and PendingID is set, and
// it is the aggregate ID.
type TriggerRejection struct {
	TargetType string `json:"target_type"`
	TargetID   string `json:"target_id"`
	Reason     string `json:"reason"`
	FireKey    string `json:"fire_key,omitempty"`
	PendingID  string `json:"pending_id,omitempty"`
}

// Aggregate returns the aggregate type and ID the event is published under.
func (r TriggerRejection) Aggregate() (aggregateType, aggregateID string) {
	if r.FireKey != "" {
		return AggregateScheduleFire, r.FireKey
	}
	return AggregateDebounceTrigger, r.PendingID
}
