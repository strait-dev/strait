package runs

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/usage"
)

// Rejection is one dropped trigger of a schedule or a debounce.
type Rejection struct {
	domain.TriggerRejection

	ProjectID string
}

// RejectionReason names the refusal err stands for, as a trigger.rejected event
// gives it. ok is false when err is no refusal known to Runs.
func RejectionReason(err error) (reason string, ok bool) {
	var invalid *InvalidTriggerError
	switch {
	case errors.As(err, &invalid):
		return string(invalid.Reason), true
	case errors.Is(err, ErrDeadLetterFull):
		return "dead_letter_full", true
	case errors.Is(err, ErrQueuedRunLimit), errors.Is(err, ErrExecutingRunLimit):
		return "project_quota", true
	case errors.Is(err, ErrJobRateLimit):
		return "rate_limit", true
	case errors.Is(err, usage.ErrOverLimit):
		return "usage_limit", true
	case errors.Is(err, domain.ErrPipelineRunLimit):
		return "run_limit", true
	case errors.Is(err, domain.ErrEnvironmentArchived):
		return "environment_archived", true
	case errors.Is(err, ErrLimitReached):
		return "limit_reached", true
	case errors.Is(err, domain.ErrIdempotencyConflict):
		return "idempotency_conflict", true
	}
	return "", false
}

// PublishRejections records the dropped triggers in tx, so each event commits
// with the decision to drop its trigger. A nil tx belongs to a store without
// transactions, which has no outbox, and records nothing.
func PublishRejections(ctx context.Context, tx store.DBTX, rejections ...Rejection) error {
	if tx == nil || len(rejections) == 0 {
		return nil
	}
	outbox, ok := tx.(store.OutboxTx)
	if !ok {
		return fmt.Errorf("publish rejected triggers: %w", events.ErrNoTransaction)
	}
	published := make([]events.Event, 0, len(rejections))
	for _, r := range rejections {
		aggregateType, aggregateID := r.Aggregate()
		published = append(published, events.Event{
			ProjectID:     r.ProjectID,
			Topic:         domain.TriggerRejectedTopic,
			AggregateType: aggregateType,
			AggregateID:   aggregateID,
			Payload:       r.TriggerRejection,
		})
	}
	if err := events.Publish(ctx, outbox, published...); err != nil {
		return fmt.Errorf("publish rejected triggers: %w", err)
	}
	return nil
}

// PublishEventRejections announces in tx every event trigger that did not start a run for an event. The row of the
// event stays locked until the commit, which orders the events of one aggregate.
func PublishEventRejections(ctx context.Context, tx store.DBTX, event *domain.InboundEvent, rejected []domain.InboundEventOutcome) error {
	if tx == nil || len(rejected) == 0 {
		return nil
	}
	outbox, ok := tx.(store.OutboxTx)
	if !ok {
		return fmt.Errorf("publish rejected event triggers: %w", events.ErrNoTransaction)
	}
	published := make([]events.Event, 0, len(rejected))
	for _, outcome := range rejected {
		published = append(published, events.Event{
			ProjectID:     event.ProjectID,
			Topic:         domain.TriggerRejectedTopic,
			AggregateType: "event",
			AggregateID:   event.ID,
			Payload: map[string]string{
				"event_id":        event.ID,
				"source_id":       event.SourceID,
				"subscription_id": outcome.SubscriptionID,
				"target_type":     outcome.TargetType,
				"target_id":       outcome.TargetID,
				"reason":          outcome.Reason,
			},
		})
	}
	if err := events.Publish(ctx, outbox, published...); err != nil {
		return fmt.Errorf("publish rejected event triggers: %w", err)
	}
	return nil
}
