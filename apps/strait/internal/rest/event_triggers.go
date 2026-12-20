package rest

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

const maxEventTriggerPurgeDays = 36500

const (
	// resourceWait is the resource type of a wait in the Record.
	resourceWait    = "event_trigger"
	fieldSourceType = "source_type"

	maxEventKeyLength = 512
	// eventTriggerPurgeBatch is the most one purge request deletes.
	eventTriggerPurgeBatch = 10000
)

func validateEventKey(key string) string {
	if key == "" {
		return "event key is required"
	}
	if len(key) > maxEventKeyLength {
		return "event key must be at most 512 characters"
	}
	for i := range len(key) {
		if key[i] < ' ' {
			return "event key contains invalid characters (control characters not allowed)"
		}
	}
	return ""
}

// serverEventKeyReason is why a caller may not name a key of the server.
const serverEventKeyReason = "event keys that start with " + domain.SpawnAwaitEventKeyPrefix +
	" belong to the server, which ends the wait of a run for its child with them"

// validateCallerEventKey is validateEventKey for a key a caller sends an event on or waits on.
// Keys that start with spawn-await: are written by the server only: an event on one would end the
// wait of a run for its child before the child ended.
func validateCallerEventKey(key string) string {
	if msg := validateEventKey(key); msg != "" {
		return msg
	}
	if strings.HasPrefix(key, domain.SpawnAwaitEventKeyPrefix) {
		return serverEventKeyReason
	}
	return ""
}

type (
	GetEventTriggerStatsInput  struct{}
	GetEventTriggerStatsOutput struct {
		Body *store.EventTriggerStats
	}
)

func (s *Server) handleGetEventTriggerStats(ctx context.Context, _ *GetEventTriggerStatsInput) (*GetEventTriggerStatsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	stats, err := s.eventTriggerStore().GetEventTriggerStatsScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get wait stats", err)
	}
	return &GetEventTriggerStatsOutput{Body: stats}, nil
}

func senderIdentity(ctx context.Context) string {
	if pid := projectIDFromContext(ctx); pid != "" {
		return "api-key:" + pid
	}
	return wordInternal
}

type purgeEventTriggersRequest struct {
	OlderThanDays int  `json:"older_than_days"`
	DryRun        bool `json:"dry_run"`
}
type PurgeEventTriggersInput struct {
	Body purgeEventTriggersRequest
}

// purgedWaits is what a purge removed, or what it would remove when it only counts.
type purgedWaits struct {
	DryRun      bool   `json:"dry_run,omitempty"`
	WouldDelete *int64 `json:"would_delete,omitempty" doc:"Only of a dry run"`
	Deleted     *int64 `json:"deleted,omitempty" doc:"Not of a dry run"`
	HasMore     *bool  `json:"has_more,omitempty" doc:"Not of a dry run: whether another purge has more to remove"`
}

type PurgeEventTriggersOutput struct {
	Body purgedWaits
}

func (s *Server) handlePurgeEventTriggers(ctx context.Context, input *PurgeEventTriggersInput) (*PurgeEventTriggersOutput, error) {
	req := input.Body
	if req.OlderThanDays < 1 {
		return nil, huma.Error400BadRequest("older_than_days must be >= 1")
	}
	if req.OlderThanDays > maxEventTriggerPurgeDays {
		return nil, huma.Error400BadRequest(fmt.Sprintf("older_than_days must be <= %d", maxEventTriggerPurgeDays))
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	before := time.Now().Add(-time.Duration(req.OlderThanDays) * 24 * time.Hour)
	if req.DryRun {
		count, err := s.eventTriggerStore().CountEventTriggersFinishedBeforeForProject(ctx, scope, before)
		if err != nil {
			return nil, internalError("failed to count waits", err)
		}
		s.emitAuditEvent(ctx, domain.AuditActionEventTriggerPurged, resourceWait, "", map[string]any{
			"dry_run":         true,
			"would_delete":    count,
			"older_than_days": req.OlderThanDays,
		})
		return &PurgeEventTriggersOutput{Body: purgedWaits{DryRun: true, WouldDelete: &count}}, nil
	}
	deleted, err := s.eventTriggerStore().DeleteEventTriggersFinishedBeforeForProject(ctx, scope, before, eventTriggerPurgeBatch)
	if err != nil {
		return nil, internalError("failed to purge waits", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventTriggerPurged, resourceWait, "", map[string]any{
		fieldDeleted:      deleted,
		"older_than_days": req.OlderThanDays,
	})
	return &PurgeEventTriggersOutput{Body: purgedWaits{Deleted: &deleted, HasMore: new(deleted >= eventTriggerPurgeBatch)}}, nil
}
