package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// Admin DLQ endpoints expose audited, RBAC-gated replacements for the
// manual SQL previously required to recover dead-lettered runs. All
// mutations write an audit entry with the actor, run id, action,
// and before/after state. Listing and replay reuse the existing
// ListDeadLetterRuns and ReplayDeadLetter helpers; unmask and purge
// use the new helpers in internal/store/dlq.go.

// requireAdminScope enforces that a key, person, or mapped machine holds the
// admin scope. Roles are read past the permission cache.
func (s *Server) requireAdminScope(ctx context.Context, scope string) error {
	actor := accessActor(ctx)
	if actor.Kind == access.KindSSEToken {
		return huma.Error403Forbidden("unknown actor type")
	}
	if actor.Kind != access.KindInternal && actor.ProjectID == "" {
		return huma.Error403Forbidden("admin scope requires project context")
	}
	err := s.authorizeContext(ctx, requestPermissions{s: s, fresh: true}, scope, access.Resource{})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, access.ErrUnavailable):
		return internalError("failed to load permissions", err)
	default:
		return huma.Error403Forbidden("missing required scope: " + scope)
	}
}

func newDLQAuditEvent(ctx context.Context, projectID, action, runID string, before, after any) (*domain.AuditEvent, error) {
	details := map[string]any{
		fieldRunID:  runID,
		fieldBefore: before,
		fieldAfter:  after,
	}
	raw, err := json.Marshal(markInternalSecret(ctx, details))
	if err != nil {
		return nil, err
	}
	actorID := actorFromContext(ctx)
	actorType, _ := ctx.Value(ctxActorTypeKey).(string)
	if actorType == "" {
		actorType = fieldAPIKey
	}
	markRequestAudited(ctx)
	return &domain.AuditEvent{
		ProjectID:    projectID,
		ActorID:      actorID,
		ActorType:    actorType,
		Action:       action,
		ResourceType: "job_run",
		ResourceID:   runID,
		Details:      raw,
	}, nil
}

// GET /v1/admin/dlq.

// ListAdminDLQInput is the typed input for the admin DLQ listing endpoint.
type ListAdminDLQInput struct {
	JobID  string `query:"job_id"`
	Masked string `query:"masked"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListAdminDLQOutput is the typed output for the admin DLQ listing endpoint.
type ListAdminDLQOutput struct {
	Body RunListResponse
}

func (s *Server) handleAdminListDLQ(ctx context.Context, input *ListAdminDLQInput) (*ListAdminDLQOutput, error) {
	if err := s.requireAdminScope(ctx, domain.ScopeDLQRead); err != nil {
		return nil, err
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	maskedFilter, err := parseMaskedFilter(input.Masked)
	if err != nil {
		return nil, err
	}
	if maskedFilter, err = s.maskedFilterFor(ctx, maskedFilter); err != nil {
		return nil, err
	}
	var jobFilter *string
	if input.JobID != "" {
		jobFilter = new(input.JobID)
	}

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	var runs []domain.JobRun
	if jobFilter != nil || maskedFilter != nil {
		runs, err = s.deadLetterStore().ListDeadLetterRunsFilteredScoped(ctx, scope, jobFilter, maskedFilter, limit+1, cursor)
	} else {
		runs, err = s.deadLetterStore().ListDeadLetterRunsScoped(ctx, scope, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list dead letter runs", err)
	}

	return &ListAdminDLQOutput{Body: runListPage(runs, limit)}, nil
}

// parseMaskedFilter reads the optional masked filter, nil for none. Anything
// else is refused, so a typo never reads as no filter.
func parseMaskedFilter(masked string) (*bool, error) {
	switch masked {
	case "true":
		return new(true), nil
	case "false":
		return new(false), nil
	case "":
		return nil, nil //nolint:nilnil // No filter was asked for.
	default:
		return nil, huma.Error400BadRequest("masked must be 'true', 'false', or omitted")
	}
}

// POST /v1/admin/dlq/{run_id}/replay.

// AdminDLQRunInput is the shared typed input for per-run DLQ mutations.
type AdminDLQRunInput struct {
	RunID string `path:"run_id"`
}

// AdminReplayDLQOutput is the typed output for the replay endpoint.
type AdminReplayDLQOutput struct {
	Body *domain.JobRun
}

//nolint:maintidx // Dead letter replay is a durability path; its checks and writes stay in one place.
func (s *Server) handleAdminReplayDLQ(ctx context.Context, input *AdminDLQRunInput) (*AdminReplayDLQOutput, error) {
	ctx, span := otel.Tracer("api").Start(ctx, "api.AdminDLQReplay")
	defer span.End()

	actorID := actorFromContext(ctx)
	span.SetAttributes(
		attribute.String("run.id", input.RunID),
		attribute.String("actor.id", actorID),
	)

	if err := s.requireAdminScope(ctx, domain.ScopeDLQReplay); err != nil {
		return nil, err
	}
	original, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("project.id", original.ProjectID))
	if !original.Status.IsDeadLetter() {
		return nil, invalidRunState(original.Status, runOperationReplay) //nolint:nilaway // the store answers a missing run with an error, never nil without one
	}
	replay, err := s.newReplayRun(ctx, original, replayRequest{route: "POST /v1/admin/dlq/{runID}/replay"})
	if err != nil {
		return nil, err
	}

	actorType, _ := ctx.Value(ctxActorTypeKey).(string)
	if actorType == "" {
		actorType = fieldAPIKey
	}
	markRequestAudited(ctx)
	// The audit row commits with the replay, or neither does.
	audit := &domain.AuditEvent{
		ActorID:      actorID,
		ActorType:    actorType,
		Action:       "dlq.replay",
		ResourceType: "job_run",
		ResourceID:   input.RunID,
	}
	if err := s.replayDeadLetter(ctx, original, replay, audit); err != nil {
		if !errors.Is(err, store.ErrRunConflict) {
			slog.Error("dlq replay failed",
				"action", "dlq.replay",
				fieldRunID, input.RunID,
				"actor_id", actorID,
				"err", err,
			)
		}
		return nil, s.replayError(err)
	}

	slog.Info("dlq replay",
		"action", "dlq.replay",
		fieldRunID, input.RunID,
		fieldProjectID, replay.run.ProjectID,
		"actor_id", actorID,
	)

	return &AdminReplayDLQOutput{Body: replay.run}, nil
}

// POST /v1/admin/dlq/{run_id}/unmask.

// AdminDLQAckOutput is a minimal success envelope for unmask/purge.
type AdminDLQAckOutput struct {
	Body struct {
		RunID string `json:"run_id"`
		OK    bool   `json:"ok"`
	}
}

func (s *Server) handleAdminUnmaskDLQ(ctx context.Context, input *AdminDLQRunInput) (*AdminDLQAckOutput, error) {
	return s.changeDLQRun(ctx, input.RunID, dlqChange{
		scope: domain.ScopeDLQReplay,
		span:  "api.AdminDLQUnmask",
		name:  "unmask",
		apply: DeadLetterStore.UnmaskDLQRun,
		snapshots: func(*domain.JobRun) (map[string]any, map[string]any) {
			return map[string]any{"masked": true}, map[string]any{"masked": false}
		},
	})
}

// POST /v1/admin/dlq/{run_id}/purge.

func (s *Server) handleAdminPurgeDLQ(ctx context.Context, input *AdminDLQRunInput) (*AdminDLQAckOutput, error) {
	return s.changeDLQRun(ctx, input.RunID, dlqChange{
		scope: domain.ScopeDLQPurge,
		span:  "api.AdminDLQPurge",
		name:  "purge",
		apply: DeadLetterStore.PurgeDLQRun,
		snapshots: func(original *domain.JobRun) (map[string]any, map[string]any) {
			return map[string]any{fieldStatus: string(original.Status), fieldJobID: original.JobID}, map[string]any{fieldDeleted: true}
		},
	})
}

// dlqChange is an unmask or a purge of a dead letter: the permission it needs,
// its names, the store write and what the audit entry shows before and after.
type dlqChange struct {
	scope     string
	span      string
	name      string
	apply     func(DeadLetterStore, context.Context, store.TenantScope, string) error
	snapshots func(original *domain.JobRun) (before, after map[string]any)
}

// changeDLQRun applies a change to a dead letter. The audit row commits with the
// change, or neither does.
func (s *Server) changeDLQRun(ctx context.Context, runID string, change dlqChange) (*AdminDLQAckOutput, error) {
	ctx, span := otel.Tracer("api").Start(ctx, change.span)
	defer span.End()

	actorID := actorFromContext(ctx)
	span.SetAttributes(
		attribute.String("run.id", runID),
		attribute.String("actor.id", actorID),
	)

	if err := s.requireAdminScope(ctx, change.scope); err != nil {
		return nil, err
	}

	original, err := s.ownedRunOrHidden(ctx, runID)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("project.id", original.ProjectID))

	action := "dlq." + change.name
	before, afterwards := change.snapshots(original)
	audit, err := newDLQAuditEvent(ctx, original.ProjectID, action, runID, before, afterwards)
	if err != nil {
		return nil, internalError("failed to audit dlq "+change.name, fmt.Errorf("run %s of project %s, actor %q: %w", runID, original.ProjectID, actorID, err))
	}

	if err := s.commitDLQChange(ctx, change, runID, original.ProjectID, audit); err != nil {
		return nil, err
	}

	slog.Info("dlq "+change.name,
		"action", action,
		fieldRunID, runID,
		fieldProjectID, original.ProjectID,
		"actor_id", actorID,
	)
	out := &AdminDLQAckOutput{}
	out.Body.RunID = runID
	out.Body.OK = true
	return out, nil
}

func (s *Server) commitDLQChange(ctx context.Context, change dlqChange, runID, projectID string, audit *domain.AuditEvent) error {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return err
	}
	err = s.runInTx(ctx, func(txStore APIStore) error {
		if err := change.apply(txStore, ctx, scope, runID); err != nil {
			return err
		}
		return record.Append(ctx, txStore, audit)
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrRunNotFound):
		return huma.Error404NotFound("run not found")
	case errors.Is(err, store.ErrRunConflict):
		return huma.Error409Conflict("run is not in dead_letter status")
	default:
		return internalError("failed to "+change.name+" dlq run", fmt.Errorf("run %s of project %s, actor %q: %w", runID, projectID, actorFromContext(ctx), err))
	}
}
