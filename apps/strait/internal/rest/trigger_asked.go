package rest

import (
	"context"
	"encoding/json"
	"fmt"

	"strait/internal/domain"
	"strait/internal/events"
)

// askedFor is who sent a trigger, for the created event of what it starts. The relay writes the entry of the trigger in
// the Record from it, so the entry exists exactly when the trigger committed. action is the action of that entry, and
// details are what the route knows and the event does not. A caller without a usable actor gets none, and the relay then
// records the run as one of the system. Call markRequestAudited when the trigger wrote something.
func (s *Server) askedFor(ctx context.Context, action string, details map[string]any) (json.RawMessage, error) {
	actorID, actorType, ok := s.validateActorForEmit(ctx, action)
	if !ok {
		return nil, nil
	}
	asked := events.Asked{
		Action: action, ActorID: actorID, ActorType: actorType,
		RemoteIP: remoteIPFromContext(ctx), UserAgent: userAgentFromContext(ctx),
		RequestID: requestIDFromContext(ctx), TraceID: traceIDFromContext(ctx),
		Details: s.redactAuditDetails(ctx, action, details),
	}
	if isInternalCaller(ctx) {
		asked.AuthKind = domain.AuditInternalSecret
	}
	encoded, err := asked.Encode()
	if err != nil {
		return nil, internalError("failed to record who asked", fmt.Errorf("%s: %w", action, err))
	}
	return encoded, nil
}

// addTagKeys names the tags of a trigger without their values, which may be a customer's data.
func addTagKeys(details map[string]any, tags map[string]string) {
	if keys := tagKeys(tags); len(keys) > 0 {
		details[fieldTagKeys] = keys
	}
}

// addKeyHash names a key of the customer by its hash.
func addKeyHash(details map[string]any, field, key string) {
	if hash := hashIdempotencyKey(key); hash != "" {
		details[field] = hash
	}
}

func (s *Server) askedForPipeline(ctx context.Context, triggeredBy string, tags map[string]string) (json.RawMessage, error) {
	details := map[string]any{fieldTriggeredBy: triggeredBy}
	addTagKeys(details, tags)
	return s.askedFor(ctx, domain.AuditActionPipelineTriggered, details)
}

// markBulkAudited is markRequestAudited for a bulk trigger that created a run.
func markBulkAudited(ctx context.Context, created int) {
	if created > 0 {
		markRequestAudited(ctx)
	}
}
