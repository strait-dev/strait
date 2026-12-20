package domain

import "slices"

// Realtime feeds of a project. Each is one pub/sub channel. An update names what changed in its own table field.
const (
	RealtimeRuns          = "job_runs"
	RealtimePipelineRuns  = "pipeline_runs"
	RealtimeEventTriggers = "event_triggers"
)

// RealtimeChannel returns the pub/sub channel of one project's feed. The project
// is part of the name, so a subscriber never receives another project's events.
func RealtimeChannel(projectID, feed string) string {
	return "events:project:" + projectID + ":" + feed
}

// RunStreamChannel returns the pub/sub channel of one run's live stream. The
// relay publishes the run's status on it; the SDK routes publish what the run
// reports while it executes.
func RunStreamChannel(runID string) string {
	return "run:" + runID
}

// RunEventType returns the webhook event type announcing that a run entered a
// state.
func RunEventType(state RunStateName) string {
	return "run." + string(state)
}

// SubscribedTo reports whether a subscription that names types gets eventType. A
// "*" entry takes every type.
func SubscribedTo(types []string, eventType string) bool {
	return slices.Contains(types, eventType) || slices.Contains(types, "*")
}

// SubscribableWebhookEventTypes returns every event type a webhook subscription
// may name: one per run state, and the undo, SLO, approval, held workflow run and failed
// cleanup events.
func SubscribableWebhookEventTypes() []string {
	states := RunStates()
	others := []string{
		WebhookEventUndoCompleted, WebhookEventUndoFailed, WebhookEventSLOBudgetWarning,
		WebhookEventApprovalRequested, WebhookEventApprovalEscalated, WebhookEventApprovalApproved,
		WebhookEventApprovalRejected, WebhookEventApprovalExpired, WebhookEventApprovalCanceled,
		WebhookEventWorkflowRunVersionHeld, WebhookEventCleanupFailed,
	}
	types := make([]string, 0, len(states)+len(others))
	for _, state := range states {
		types = append(types, RunEventType(state))
	}
	return append(types, others...)
}

// NormalizeWebhookKinds returns the kinds a webhook subscription asks for, each once and in one order, and nil for every
// kind: no kinds, or all of them. An unknown kind is an UnknownValueError.
func NormalizeWebhookKinds(kinds []RunKind) ([]RunKind, error) {
	for _, kind := range kinds {
		if !kind.Valid() {
			return nil, &UnknownValueError{Subject: runKindSubject}
		}
	}
	named := slices.DeleteFunc(RunKinds(), func(kind RunKind) bool { return !slices.Contains(kinds, kind) })
	if len(named) == 0 || len(named) == len(runKinds) {
		return nil, nil
	}
	return named, nil
}

// Usage topics. Each is written to the outbox in the transaction that used up the limit or
// recorded the breach. A meter change publishes nothing.
const (
	// TopicUsageLimitReached announces that a project used up a configured limit.
	TopicUsageLimitReached = "usage.limit_reached"
	// TopicBudgetBreached announces a breached cost budget, once per period and limit.
	TopicBudgetBreached = "budget.breached"
)
