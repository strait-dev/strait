package domain

import "time"

// StoredEvent is an event as it is read back: what came in, who sent it, and what it did.
type StoredEvent struct {
	InboundEvent

	// EventKey is the key of the waits the event is for, or empty.
	EventKey string
	// EnvironmentID is the environment of the sender, or empty for one that is bound to none.
	EnvironmentID string
	SentBy        string
	// DeliveredAt is when every wait that was open on the key had been looked at. It is nil until then, and
	// for an event with no key.
	DeliveredAt *time.Time
	// EndedWaits are waits the event ended. The read of one event fills them, and a list does not.
	EndedWaits []EndedWait
	// MoreEndedWaits means the event ended more waits than EndedWaits has.
	MoreEndedWaits bool
}

// EndedWait is a wait that an event ended, and the run that waited.
type EndedWait struct {
	WaitID string
	RunID  string
}
