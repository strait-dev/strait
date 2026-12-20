package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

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

// ListDeadLettersInput filters the dead letters of the project.
type ListDeadLettersInput struct {
	Kind          string `query:"kind" enum:"job,workflow" doc:"Only the dead letters of one kind of run"`
	TargetID      string `query:"target_id" doc:"Only the dead letters of one job or workflow"`
	FailureReason string `query:"failure_reason" doc:"Only the runs whose last attempt failed for this reason"`
	Masked        string `query:"masked" doc:"true lists only hidden dead letters, false only the others."`
	From          string `query:"from" doc:"Only the runs that were created at this RFC 3339 time or later"`
	To            string `query:"to" doc:"Only the runs that were created before this RFC 3339 time"`
	Limit         string `query:"limit"`
	Cursor        string `query:"cursor"`
}

func (s *Server) handleListDeadLetters(ctx context.Context, input *ListDeadLettersInput) (*RunPageOutput, error) {
	filter, err := input.filter()
	if err != nil {
		return nil, err
	}
	if filter.Masked, err = s.maskedFilterFor(ctx, filter.Masked); err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.deadLetterStore().ListDeadLetters(ctx, scope, filter)
	if err != nil {
		return nil, internalError("failed to list dead letters", err)
	}
	page, err := s.callRunPage(ctx, rows, filter.Limit-1)
	if err != nil {
		return nil, err
	}
	return &RunPageOutput{Body: page}, nil
}

// filter is the query as the store takes it, with one row more than a page holds, which tells that there is a next one.
func (input *ListDeadLettersInput) filter() (store.DeadLetterFilter, error) {
	var (
		filter store.DeadLetterFilter
		err    error
	)
	if filter.Kinds, err = runKindFilter(input.Kind); err != nil {
		return filter, err
	}
	if filter.TargetID, err = idFilter(fieldTargetID, input.TargetID, domain.IDPrefixJob, domain.IDPrefixWorkflow); err != nil {
		return filter, err
	}
	reason, err := parseFailureReasonFilter(input.FailureReason)
	if err != nil {
		return filter, err
	}
	if reason != "" {
		filter.FailureReasons = []domain.FailureReason{reason}
	}
	if filter.Masked, err = parseMaskedFilter(input.Masked); err != nil {
		return filter, err
	}
	if filter.From, err = timeFilter("from", input.From); err != nil {
		return filter, err
	}
	if filter.To, err = timeFilter("to", input.To); err != nil {
		return filter, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return filter, huma.Error400BadRequest(err.Error())
	}
	filter.Limit, filter.Cursor = limit+1, cursor
	return filter, nil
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

// AdminDLQRunInput names the dead letter to unhide or to purge.
type AdminDLQRunInput struct {
	RunID string `path:"run_id"`
}

// POST /v2/dead-letters/{run_id}/unhide.

// AdminDLQAckOutput is a minimal success envelope for unmask/purge.
type AdminDLQAckOutput struct {
	Body struct {
		RunID string `json:"run_id"`
		OK    bool   `json:"ok"`
	}
}

func (s *Server) handleAdminUnmaskDLQ(ctx context.Context, input *AdminDLQRunInput) (*AdminDLQAckOutput, error) {
	return s.changeDLQRun(ctx, input.RunID, dlqChange{
		scope: domain.PermissionDeadLettersReplay,
		span:  "api.AdminDLQUnmask",
		name:  "unmask",
		apply: DeadLetterStore.UnmaskDLQRun,
		snapshots: func(*domain.JobRun) (map[string]any, map[string]any) {
			return map[string]any{"masked": true}, map[string]any{"masked": false}
		},
	})
}

// POST /v2/dead-letters/{run_id}/purge.

func (s *Server) handleAdminPurgeDLQ(ctx context.Context, input *AdminDLQRunInput) (*AdminDLQAckOutput, error) {
	return s.changeDLQRun(ctx, input.RunID, dlqChange{
		scope: domain.PermissionDeadLettersPurge,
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
	case errors.Is(err, store.ErrRunConflict):
		return &typedAPIError{status: http.StatusConflict, apiError: APIError{
			Code: ErrorCodeInvalidRunStatus, Message: "run is not in dead_letter status",
		}}
	default:
		return internalError("failed to "+change.name+" dlq run", fmt.Errorf("run %s of project %s, actor %q: %w", runID, projectID, actorFromContext(ctx), err))
	}
}
