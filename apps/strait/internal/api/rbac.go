package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/usage"
)

// validateCallerCanGrantPermissions checks that the caller holds every
// permission it is about to give someone else; see access.CanGrant. A person's
// own permissions are read from their role.
func (s *Server) validateCallerCanGrantPermissions(ctx context.Context, requested []string) error {
	actor := accessActor(ctx)
	held, err := s.heldPermissions(ctx, actor)
	if err != nil {
		slog.Warn("failed to load caller permissions for escalation check", fieldError, err)
		return huma.Error403Forbidden("unable to verify caller permissions")
	}
	if err := access.CanGrant(actor, held, requested); err != nil {
		return huma.Error403Forbidden(access.Reason(err, "cannot grant permission"))
	}
	return nil
}

// heldPermissions is what the caller may pass on: a key's scopes, or what a
// person's role in the project gives, which is nothing without both.
func (s *Server) heldPermissions(ctx context.Context, actor access.Actor) ([]string, error) {
	if actor.Kind != access.KindUser {
		return actor.Scopes, nil
	}
	if actor.ProjectID == "" || actor.ID == "" {
		return nil, nil
	}
	scope, err := store.NewProjectScope(actor.ProjectID)
	if err != nil {
		return nil, err
	}
	return s.roleStore().GetUserPermissionsScoped(ctx, scope, actor.ID)
}

const (
	maxRoleChainDepth = 20
	// roleScanLimit is the most roles worth walking without an index.
	roleScanLimit = 128
)

func (s *Server) rolePermissionsIncludingParents(ctx context.Context, projectID string, permissions []string, parentRoleID string) ([]string, error) {
	effective := append([]string{}, permissions...)
	if parentRoleID == "" {
		return effective, nil
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	currentParent := parentRoleID
	for depth := 0; currentParent != ""; depth++ {
		if depth >= maxRoleChainDepth {
			return nil, huma.Error400BadRequest("parent role chain is too deep")
		}
		if _, ok := seen[currentParent]; ok {
			return nil, huma.Error400BadRequest("parent role chain contains a cycle")
		}
		seen[currentParent] = struct{}{}
		parent, err := s.roleStore().GetProjectRole(ctx, scope, currentParent)
		if err != nil {
			if errors.Is(err, store.ErrRoleNotFound) {
				return nil, huma.Error400BadRequest("parent role not found")
			}
			return nil, internalError("failed to verify parent role", err)
		}
		if parent.ProjectID != "" && parent.ProjectID != projectID {
			return nil, huma.Error400BadRequest("parent role not found")
		}
		effective = append(effective, parent.Permissions...)
		currentParent = parent.ParentRoleID
	}
	return effective, nil
}

func (s *Server) usersAffectedByRoleMutation(ctx context.Context, projectID, roleID string) ([]string, error) {
	roles, err := s.listAllProjectRolesForInvalidation(ctx, projectID)
	if err != nil {
		return nil, err
	}
	affectedRoles := map[string]struct{}{roleID: {}}
	if len(roles) <= roleScanLimit {
		markAffectedRolesByScan(roles, affectedRoles)
		return usersWithAffectedRoles(ctx, s, projectID, affectedRoles)
	}

	roleIndex := make(map[string]int, len(roles))
	for i := range roles {
		roleIndex[roles[i].ID] = i
	}
	firstChild := make([]int, len(roles))
	nextSibling := make([]int, len(roles))
	for i := range roles {
		firstChild[i] = -1
		nextSibling[i] = -1
	}
	for i := range roles {
		parentIdx, ok := roleIndex[roles[i].ParentRoleID]
		if !ok {
			continue
		}
		nextSibling[i] = firstChild[parentIdx]
		firstChild[parentIdx] = i
	}
	startIdx, ok := roleIndex[roleID]
	if !ok {
		return usersWithAffectedRoles(ctx, s, projectID, affectedRoles)
	}
	queue := []int{startIdx}
	for len(queue) > 0 {
		parentIdx := queue[0]
		queue = queue[1:]
		for childIdx := firstChild[parentIdx]; childIdx >= 0; childIdx = nextSibling[childIdx] {
			childID := roles[childIdx].ID
			if _, alreadyAffected := affectedRoles[childID]; alreadyAffected {
				continue
			}
			affectedRoles[childID] = struct{}{}
			queue = append(queue, childIdx)
		}
	}

	return usersWithAffectedRoles(ctx, s, projectID, affectedRoles)
}

func markAffectedRolesByScan(roles []domain.ProjectRole, affectedRoles map[string]struct{}) {
	for changed := true; changed; {
		changed = false
		for i := range roles {
			if roles[i].ParentRoleID == "" {
				continue
			}
			if _, parentAffected := affectedRoles[roles[i].ParentRoleID]; !parentAffected {
				continue
			}
			if _, alreadyAffected := affectedRoles[roles[i].ID]; alreadyAffected {
				continue
			}
			affectedRoles[roles[i].ID] = struct{}{}
			changed = true
		}
	}
}

// usersWithAffectedRoles reads only the holders of the affected roles, however
// many other members the project has.
func usersWithAffectedRoles(ctx context.Context, s *Server, projectID string, affectedRoles map[string]struct{}) ([]string, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.roleStore().ListMemberUserIDsByRolesScoped(ctx, scope, slices.Collect(maps.Keys(affectedRoles)))
}

func (s *Server) listAllProjectRolesForInvalidation(ctx context.Context, projectID string) ([]domain.ProjectRole, error) {
	return listAllPages(ctx, projectID, s.roleStore().ListProjectRolesScoped, func(r *domain.ProjectRole) domain.PageCursor {
		return domain.NewPageCursor(r.CreatedAt, r.ID)
	})
}

// listAllPages reads every row of a project's listing, a page at a time.
func listAllPages[T any](
	ctx context.Context,
	projectID string,
	list func(context.Context, store.ProjectScope, int, *domain.PageCursor) ([]T, error),
	after func(*T) domain.PageCursor,
) ([]T, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	var (
		out    []T
		cursor *domain.PageCursor
	)
	for {
		rows, err := list(ctx, scope, maxPageLimit+1, cursor)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return out, nil
		}
		page := rows
		hasMore := len(rows) > maxPageLimit
		if hasMore {
			page = rows[:maxPageLimit]
		}
		if cursor == nil && !hasMore {
			return page, nil
		}
		out = append(out, page...)
		if !hasMore {
			return out, nil
		}
		cursor = new(after(&page[len(page)-1]))
	}
}

//nolint:contextcheck,nolintlint // a committed role change is invalidated even when the caller has gone.
func (s *Server) invalidatePermissionCacheForUsers(projectID string, userIDs []string) {
	for _, userID := range userIDs {
		s.invalidatePermissionCacheForUser(context.Background(), projectID, userID)
	}
}

// invalidatePermissionCacheForUser bars every cached copy of a user's
// permissions. The cache keeps the higher of two versions, so the barrier is a
// timestamp, which outranks any row version a cache holds.
//
//nolint:contextcheck // a caller without a context still invalidates.
func (s *Server) invalidatePermissionCacheForUser(ctx context.Context, projectID, userID string) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.permCache.InvalidateWithVersionContext(ctx, projectID, userID, time.Now().UnixNano())
}

type createRoleRequest struct {
	Name         string   `json:"name" validate:"required,max=255"`
	Description  string   `json:"description" validate:"max=2000"`
	Permissions  []string `json:"permissions" validate:"required,min=1"`
	ParentRoleID string   `json:"parent_role_id,omitempty"`
}

// errAuditDetailsMarshal flags a programmer/serialization failure that
// callers running inside a transaction must surface so the surrounding
// mutation rolls back instead of committing without an audit row. Plain
// "skip the event" decisions (config nil, validation rejected the
// actor, etc.) return (nil, nil) so fire-and-forget callers can keep
// going.
var errAuditDetailsMarshal = errors.New("audit event details marshal failed")

// buildAuditEvent runs the validation, actor resolution, and details
// marshaling steps that emitAuditEvent performs but stops short of
// persisting.
//
// Return shape:
//   - (event, nil): caller should persist the event.
//   - (nil,   nil): intentional skip (config disabled, unknown
//     audit action, validateActorForEmit declined).
//     Fire-and-forget callers ignore; tx callers
//     simply do not insert.
//   - (nil,   err): internal failure (currently only details
//     marshal). tx callers MUST abort so the
//     surrounding mutation does not commit without
//     an audit row. fire-and-forget callers log and
//     drop because there is nothing actionable.
//
// This is split out so callers that need atomic-with-transaction audit
// inserts can construct the event up front, pass it into the tx via
// record.Append, and have the whole unit roll back together.
func (s *Server) buildAuditEvent(ctx context.Context, action, resourceType, resourceID string, details map[string]any) (*domain.AuditEvent, error) {
	return s.buildAuditEventForProject(ctx, "", action, resourceType, resourceID, details)
}

// buildAuditEventForProject is buildAuditEvent with an explicit project id for
// a caller that knows it without putting it on the request context.
func (s *Server) buildAuditEventForProject(ctx context.Context, projectID, action, resourceType, resourceID string, details map[string]any) (*domain.AuditEvent, error) {
	if s.config == nil {
		return nil, nil //nolint:nilnil // A nil event is one that is not recorded.
	}
	if !s.knownAuditAction(ctx, action, resourceType, resourceID) {
		return nil, nil //nolint:nilnil // A nil event is one that is not recorded.
	}
	actorID, actorType, ok := s.validateActorForEmit(ctx, action)
	if !ok {
		return nil, nil //nolint:nilnil // A nil event is one that is not recorded.
	}
	detailsJSON, err := s.marshalAndCapDetails(ctx, action, markInternalSecret(ctx, details))
	if err != nil {
		slog.Warn("failed to marshal audit event details", "action", action, fieldError, err)
		return nil, errAuditDetailsMarshal
	}
	return s.auditEventFromContext(ctx, projectID, actorID, actorType, action, resourceType, resourceID, detailsJSON), nil
}

// buildOrDropAuditEvent builds the event for a caller that cannot return an
// error: a fire-and-forget emitter. It returns nil when there is nothing to
// write. A rejected action or actor is dropped by buildAuditEvent; details that
// cannot be marshaled are counted here as a drop with a reason of their own,
// so a dashboard tells a marshal bug from a store outage.
func (s *Server) buildOrDropAuditEvent(ctx context.Context, action, resourceType, resourceID string, details map[string]any) *domain.AuditEvent {
	return s.buildOrDropAuditEventForProject(ctx, "", action, resourceType, resourceID, details)
}

func (s *Server) buildOrDropAuditEventForProject(ctx context.Context, projectID, action, resourceType, resourceID string, details map[string]any) *domain.AuditEvent {
	ev, err := s.buildAuditEventForProject(ctx, projectID, action, resourceType, resourceID, details)
	if err != nil {
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String(fieldReason, "details_marshal_failed")))
		}
		return nil
	}
	return ev
}

func (s *Server) emitAuditEvent(ctx context.Context, action, resourceType, resourceID string, details map[string]any) {
	ev := s.buildOrDropAuditEvent(ctx, action, resourceType, resourceID, details)
	if ev == nil {
		return
	}
	// An event for another project cannot ride on a request transaction pinned
	// to the caller's project: the chain head and row level security belong to
	// the caller's project. Hand it to the committer after the request ends so
	// it lands in the target project's chain.
	if scopedProject, ok := store.ScopedProject(ctx); ok && ev.ProjectID != "" && ev.ProjectID != scopedProject {
		s.dispatchAuditEventAsync(ctx, ev)
		return
	}
	if err := record.Append(ctx, s.auditStore(), ev); err != nil {
		slog.Warn("failed to create audit event", "action", action, fieldResourceType, resourceType, "resource_id", resourceID, fieldError, err)
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String(fieldReason, "sync_write_failed")))
		}
	}
}

// createRequiredAuditEvent persists an audit row for security-sensitive
// operations that must fail closed when they cannot be audited before
// returning protected data.
func (s *Server) createRequiredAuditEvent(ctx context.Context, action, resourceType, resourceID string, details map[string]any) error {
	ev, err := s.buildAuditEvent(ctx, action, resourceType, resourceID, details)
	if err != nil {
		return err
	}
	if ev == nil {
		return errors.New("audit event was not built")
	}
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return record.Append(auditCtx, s.auditStore(), ev)
}

type (
	CreateRoleInput  struct{ Body createRoleRequest }
	CreateRoleOutput struct{ Body *domain.ProjectRole }
)

func (s *Server) handleCreateRole(ctx context.Context, input *CreateRoleInput) (*CreateRoleOutput, error) {
	if err := requireProjectWideScope(ctx, "role management"); err != nil {
		return nil, err
	}
	req := input.Body
	if err := domain.ValidateScopes(req.Permissions); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	effectivePermissions, err := s.rolePermissionsIncludingParents(ctx, projectID, req.Permissions, req.ParentRoleID)
	if err != nil {
		return nil, err
	}
	if err := s.validateCallerCanGrantPermissions(ctx, effectivePermissions); err != nil {
		return nil, err
	}
	role := &domain.ProjectRole{ProjectID: projectID, Name: req.Name, Description: req.Description, Permissions: req.Permissions, ParentRoleID: req.ParentRoleID}
	if err := s.roleStore().CreateProjectRole(ctx, role); err != nil {
		if errors.Is(err, store.ErrRoleParentCycle) {
			return nil, huma.Error400BadRequest("parent role would create a cycle")
		}
		return nil, internalError("failed to create role", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionRoleCreated, "role", role.ID, map[string]any{fieldName: role.Name, "description": role.Description, "permissions": role.Permissions, "parent_role": role.ParentRoleID, fieldProjectID: role.ProjectID, "is_system": role.IsSystem, "change_source": "rbac_api"})
	return &CreateRoleOutput{Body: role}, nil
}

type ListRolesInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListRolesOutput struct{ Body PaginatedResponse }

func (s *Server) handleListRoles(ctx context.Context, input *ListRolesInput) (*ListRolesOutput, error) {
	if err := requireProjectWideScope(ctx, "role management"); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	roles, err := s.roleStore().ListProjectRolesScoped(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list roles", err)
	}
	return &ListRolesOutput{Body: paginatedResult(roles, limit, func(role domain.ProjectRole) string { return rowCursor(role.CreatedAt, role.ID) })}, nil
}

type GetRoleInput struct {
	RoleID         string `path:"roleID"`
	IncludeLineage string `query:"include_lineage"`
}
type GetRoleOutput struct{ Body any }

func (s *Server) handleGetRole(ctx context.Context, input *GetRoleInput) (*GetRoleOutput, error) {
	if err := requireProjectWideScope(ctx, "role management"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	role, err := ownedRole(ctx, s.roleStore(), scope, input.RoleID)
	if err != nil {
		return nil, err
	}
	if input.IncludeLineage != "true" {
		return &GetRoleOutput{Body: role}, nil
	}
	lineage, err := s.roleLineage(ctx, scope, role.ParentRoleID)
	if err != nil {
		return nil, err
	}
	return &GetRoleOutput{Body: map[string]any{"role": role, "lineage": lineage}}, nil
}

// roleLineage is the parents of a role, nearest first, as far as the caller may
// see them.
func (s *Server) roleLineage(ctx context.Context, scope store.ProjectScope, currentParent string) ([]domain.ProjectRole, error) {
	lineage := make([]domain.ProjectRole, 0, 4)
	for depth := 0; depth < 20 && currentParent != ""; depth++ {
		parent, parentErr := s.roleStore().GetProjectRole(ctx, scope, currentParent)
		if parentErr != nil {
			if errors.Is(parentErr, store.ErrRoleNotFound) {
				break
			}
			return nil, internalError("failed to load role lineage", parentErr)
		}
		// Stop the lineage walk at the first parent that does not belong to
		// the caller's project (system roles have empty ProjectID and are
		// always visible). Without this guard, a misconfigured role chain
		// could leak the existence and contents of cross-project roles.
		if parent.ProjectID != "" {
			if callerProjectID := projectIDFromContext(ctx); callerProjectID != "" && parent.ProjectID != callerProjectID {
				break
			}
		}
		lineage = append(lineage, *parent)
		currentParent = parent.ParentRoleID
	}
	return lineage, nil
}

type updateRoleRequest struct {
	Name         string   `json:"name" validate:"required,max=255"`
	Description  string   `json:"description" validate:"max=2000"`
	Permissions  []string `json:"permissions" validate:"required,min=1"`
	ParentRoleID string   `json:"parent_role_id,omitempty"`
}
type UpdateRoleInput struct {
	RoleID string `path:"roleID"`
	Body   updateRoleRequest
}
type UpdateRoleOutput struct{ Body *domain.ProjectRole }

func (s *Server) handleUpdateRole(ctx context.Context, input *UpdateRoleInput) (*UpdateRoleOutput, error) {
	if err := requireProjectWideScope(ctx, "role management"); err != nil {
		return nil, err
	}
	req := input.Body
	if err := domain.ValidateScopes(req.Permissions); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	roleID := input.RoleID
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	previousRole, err := ownedRole(ctx, s.roleStore(), scope, roleID)
	if err != nil {
		return nil, err
	}
	effectivePermissions, err := s.rolePermissionsIncludingParents(ctx, previousRole.ProjectID, req.Permissions, req.ParentRoleID)
	if err != nil {
		return nil, err
	}
	if err := s.validateCallerCanGrantPermissions(ctx, effectivePermissions); err != nil {
		return nil, err
	}
	affectedUsers, err := s.usersAffectedByRoleMutation(ctx, previousRole.ProjectID, roleID)
	if err != nil {
		return nil, internalError("failed to load role assignments", err)
	}
	role := &domain.ProjectRole{ID: roleID, Name: req.Name, Description: req.Description, Permissions: req.Permissions, ParentRoleID: req.ParentRoleID}
	updated, err := s.updateRole(ctx, scope, role)
	if err != nil {
		return nil, err
	}
	s.invalidatePermissionCacheForUsers(previousRole.ProjectID, affectedUsers)
	s.emitAuditEvent(ctx, domain.AuditActionRoleUpdated, "role", roleID, map[string]any{fieldChanges: map[string]any{fieldBefore: previousRole, fieldAfter: updated}})
	return &UpdateRoleOutput{Body: updated}, nil
}

// updateRole stores the role and returns it as it now reads.
func (s *Server) updateRole(ctx context.Context, scope store.ProjectScope, role *domain.ProjectRole) (*domain.ProjectRole, error) {
	err := s.changeRoles(ctx, scope, func(ctx context.Context) error {
		return s.roles().Update(ctx, scope, role)
	})
	if err != nil {
		switch {
		case errors.Is(err, access.ErrAdminOnly):
			return nil, huma.Error403Forbidden(access.AdminOnlyReason)
		case errors.Is(err, access.ErrLastAdmin):
			return nil, huma.Error409Conflict(access.LastAdminReason)
		case errors.Is(err, store.ErrRoleNotFound):
			return nil, huma.Error404NotFound("role not found or is a system role")
		case errors.Is(err, store.ErrRoleParentCycle):
			return nil, huma.Error400BadRequest("parent role would create a cycle")
		}
		return nil, internalError("failed to update role", err)
	}
	updated, err := s.roleStore().GetProjectRole(ctx, scope, role.ID)
	if err != nil {
		if errors.Is(err, store.ErrRoleNotFound) {
			return nil, huma.Error404NotFound("role not found")
		}
		return nil, internalError("failed to load updated role", err)
	}
	if updated == nil {
		return role, nil
	}
	return updated, nil
}

type DeleteRoleInput struct {
	RoleID string `path:"roleID"`
}

func (s *Server) handleDeleteRole(ctx context.Context, input *DeleteRoleInput) (*struct{}, error) {
	if err := requireProjectWideScope(ctx, "role management"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	role, err := findRole(ctx, s.roleStore(), scope, input.RoleID)
	if err != nil {
		return nil, lookupError(err, store.ErrRoleNotFound, "role not found or is a system role", "failed to get role")
	}

	affectedUsers, err := s.usersAffectedByRoleMutation(ctx, role.ProjectID, input.RoleID)
	if err != nil {
		return nil, internalError("failed to load role assignments", err)
	}
	err = s.changeRoles(ctx, scope, func(ctx context.Context) error {
		return s.roles().Delete(ctx, scope, input.RoleID)
	})
	if err != nil {
		if errors.Is(err, access.ErrAdminOnly) {
			return nil, huma.Error403Forbidden(access.AdminOnlyReason)
		}
		if errors.Is(err, access.ErrLastAdmin) {
			return nil, huma.Error409Conflict(access.LastAdminReason)
		}
		if errors.Is(err, store.ErrRoleNotFound) {
			return nil, huma.Error404NotFound("role not found or is a system role")
		}
		return nil, internalError("failed to delete role", err)
	}
	s.invalidatePermissionCacheForUsers(role.ProjectID, affectedUsers)
	slog.Info("role deleted", "role_id", input.RoleID, "actor", actorFromContext(ctx), fieldProjectID, projectIDFromContext(ctx))
	s.emitAuditEvent(ctx, domain.AuditActionRoleDeleted, "role", input.RoleID, nil)
	return noBody[struct{}]()
}

// Members.
type assignMemberRequest struct {
	UserID string `json:"user_id" validate:"required"`
	RoleID string `json:"role_id" validate:"required"`
}
type bulkAssignMembersRequest struct {
	Items []assignMemberRequest `json:"items" validate:"required,min=1"`
}
type bulkAssignMemberResult struct {
	UserID string `json:"user_id"`
	RoleID string `json:"role_id"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

type (
	AssignMemberInput  struct{ Body assignMemberRequest }
	AssignMemberOutput struct{ Body *domain.ProjectMemberRole }
)

func (s *Server) handleAssignMember(ctx context.Context, input *AssignMemberInput) (*AssignMemberOutput, error) {
	if err := requireProjectWideScope(ctx, "member management"); err != nil {
		return nil, err
	}
	req := input.Body
	// Prevent self-assignment: callers cannot assign roles to themselves.
	caller := actorFromContext(ctx)
	if caller != "" && caller == req.UserID {
		return nil, huma.Error403Forbidden("cannot assign a role to yourself")
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	targetRole, err := s.roleStore().GetProjectRole(ctx, scope, req.RoleID)
	if err != nil {
		if errors.Is(err, store.ErrRoleNotFound) {
			return nil, huma.Error400BadRequest("role not found")
		}
		return nil, internalError("failed to verify role", err)
	}
	if targetRole.ProjectID != "" && targetRole.ProjectID != projectIDFromContext(ctx) {
		return nil, huma.Error400BadRequest("role not found")
	}
	effectivePermissions, err := s.rolePermissionsIncludingParents(ctx, projectIDFromContext(ctx), targetRole.Permissions, targetRole.ParentRoleID)
	if err != nil {
		return nil, err
	}
	if err := s.validateCallerCanGrantPermissions(ctx, effectivePermissions); err != nil {
		return nil, err
	}
	m := &domain.ProjectMemberRole{ProjectID: projectIDFromContext(ctx), UserID: req.UserID, RoleID: req.RoleID, GrantedBy: caller}
	if err := s.assignMemberRoleWithLimit(ctx, m); err != nil {
		return nil, err
	}
	s.invalidatePermissionCacheForUser(ctx, m.ProjectID, m.UserID)
	s.emitAuditEvent(ctx, domain.AuditActionPermissionGranted, "role", m.RoleID, map[string]any{fieldUserID: m.UserID, fieldProjectID: m.ProjectID})
	return &AssignMemberOutput{Body: m}, nil
}

type selfGrantRoleRequest struct {
	RoleID string `json:"role_id" validate:"required"`
}

type SelfGrantRoleInput struct{ Body selfGrantRoleRequest }

// handleSelfGrantRole gives the calling organization owner a role in the
// project. The grant and its audit event commit together.
func (s *Server) handleSelfGrantRole(ctx context.Context, input *SelfGrantRoleInput) (*AssignMemberOutput, error) {
	if err := requireProjectWideScope(ctx, "member management"); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	actor := accessActor(ctx)
	if err := s.organizations().CanSelfGrant(ctx, actor, projectID); err != nil {
		return nil, accessError(err)
	}
	roleID := input.Body.RoleID
	if _, err := s.roleStore().GetProjectRole(ctx, scope, roleID); err != nil {
		if errors.Is(err, store.ErrRoleNotFound) {
			return nil, huma.Error400BadRequest("role not found")
		}
		return nil, internalError("failed to verify role", err)
	}
	member := &domain.ProjectMemberRole{ProjectID: projectID, UserID: actor.ID, RoleID: roleID, GrantedBy: actor.ID}
	event, err := s.buildAuditEvent(ctx, domain.AuditActionPermissionGranted, "role", roleID, map[string]any{fieldUserID: actor.ID, fieldProjectID: projectID})
	if err != nil || event == nil {
		return nil, internalError("failed to build audit event", err)
	}
	err = s.runInTx(ctx, func(txStore APIStore) error {
		if err := access.RoleError(projects.NewService(txStore).AssignRole(ctx, member)); err != nil {
			return err
		}
		return txStore.AppendAuditEvents(ctx, event)
	})
	if err != nil {
		return nil, assignRoleError(err)
	}
	s.invalidatePermissionCacheForUser(ctx, projectID, actor.ID)
	return &AssignMemberOutput{Body: member}, nil
}

type (
	BulkAssignMembersInput  struct{ Body bulkAssignMembersRequest }
	BulkAssignMembersOutput struct{ Body any }
)

func (s *Server) handleBulkAssignMembers(ctx context.Context, input *BulkAssignMembersInput) (*BulkAssignMembersOutput, error) {
	if err := requireProjectWideScope(ctx, "member management"); err != nil {
		return nil, err
	}
	req := input.Body
	projectID := projectIDFromContext(ctx)
	actor := actorFromContext(ctx)
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	// An item that adds a member takes the member limit lock, and every item takes
	// the project admin lock: the first is taken before the second ever is
	// (specs/bulk-item-locks).
	if err := s.lockCreate(ctx, projectID, usage.LimitMembers); err != nil {
		return nil, err
	}
	results := make([]bulkAssignMemberResult, 0, len(req.Items))
	for _, item := range req.Items {
		reason, err := s.assignBulkMember(ctx, scope, projectID, actor, item)
		if err != nil {
			return nil, err
		}
		result := bulkAssignMemberResult{UserID: item.UserID, RoleID: item.RoleID, Status: "assigned"}
		if reason != "" {
			result.Status, result.Error = fieldError, reason
		}
		results = append(results, result)
	}
	return &BulkAssignMembersOutput{Body: map[string]any{fieldResults: results, fieldTotal: len(results)}}, nil
}

// assignBulkMember assigns one item. It returns why the item was refused, or ""
// when the role was assigned. An error ends the whole request.
func (s *Server) assignBulkMember(ctx context.Context, scope store.ProjectScope, projectID, actor string, item assignMemberRequest) (string, error) {
	if item.UserID == "" || item.RoleID == "" {
		return "user_id and role_id are required", nil
	}
	if actor != "" && actor == item.UserID {
		return "cannot assign a role to yourself", nil
	}
	targetRole, err := s.roleStore().GetProjectRole(ctx, scope, item.RoleID)
	if err != nil {
		if errors.Is(err, store.ErrRoleNotFound) {
			return "role not found", nil
		}
		return "", internalError("failed to verify role", err)
	}
	if targetRole.ProjectID != "" && targetRole.ProjectID != projectID {
		return "role not found", nil
	}
	failure := s.runItem(ctx, "bulk assign member", func(itemCtx context.Context) error {
		effectivePermissions, err := s.rolePermissionsIncludingParents(itemCtx, projectID, targetRole.Permissions, targetRole.ParentRoleID)
		if err != nil {
			return fmt.Errorf("read role permissions: %w", err)
		}
		if err := s.validateCallerCanGrantPermissions(itemCtx, effectivePermissions); err != nil {
			return err
		}
		return s.assignMemberRoleWithLimit(itemCtx, &domain.ProjectMemberRole{ProjectID: projectID, UserID: item.UserID, RoleID: item.RoleID, GrantedBy: actor})
	}, "role_id", item.RoleID)
	if failure != nil {
		return failure.message, nil
	}
	s.invalidatePermissionCacheForUser(ctx, projectID, item.UserID)
	s.emitAuditEvent(ctx, domain.AuditActionPermissionGranted, "role", item.RoleID, map[string]any{fieldUserID: item.UserID, fieldProjectID: projectID, "bulk": true})
	return "", nil
}

// assignRoleError is the answer to a role the store did not assign.
func assignRoleError(err error) error {
	var statusErr huma.StatusError
	switch {
	case errors.As(err, &statusErr):
		return err
	case errors.Is(err, projects.ErrNotOrgMember):
		return huma.Error400BadRequest(notOrgMemberMessage)
	case errors.Is(err, access.ErrAdminOnly):
		return huma.Error403Forbidden(access.AdminOnlyReason)
	case errors.Is(err, access.ErrLastAdmin):
		return huma.Error409Conflict(access.LastAdminReason)
	}
	return internalError("failed to assign role", err)
}

// assignMemberRoleWithLimit assigns the role, first admitting a user who is not
// yet a member of the project against the project's member limit. The count and
// the insert run in the request transaction under a per-project lock (see
// admitCreate), so two assignments at limit minus one cannot both pass. A user
// who already holds a role is only being reassigned and takes no new slot. A
// failed member lookup refuses the assignment instead of skipping the limit.
// Every error it returns names its status.
func (s *Server) assignMemberRoleWithLimit(ctx context.Context, m *domain.ProjectMemberRole) error {
	if err := s.admitNewMember(ctx, m); err != nil {
		return err
	}
	scope, err := requestProjectScope(m.ProjectID)
	if err != nil {
		return err
	}
	// The member limit lock is taken above, before the project admin lock, as in a
	// bulk request (specs/bulk-item-locks).
	err = s.changeRoles(ctx, scope, func(ctx context.Context) error {
		return access.RoleError(s.projectService().AssignRole(ctx, m))
	})
	if err != nil {
		return assignRoleError(err)
	}
	return nil
}

// admitNewMember counts a user who holds no role in the project against the
// member limit.
func (s *Server) admitNewMember(ctx context.Context, m *domain.ProjectMemberRole) error {
	if s.resourceLimit == nil {
		return nil
	}
	scope, err := requestProjectScope(m.ProjectID)
	if err != nil {
		return err
	}
	existing, err := s.roleStore().GetMemberRoleScoped(ctx, scope, m.UserID)
	if err != nil {
		return internalError("limit check failed", fmt.Errorf("read the current member of project %s: %w", m.ProjectID, err))
	}
	if existing != nil {
		return nil
	}
	return s.admitCreate(ctx, m.ProjectID, usage.LimitMembers)
}

// roles is the access module's role changes over the server's store.
func (s *Server) roles() access.Roles {
	return access.Roles{Store: s.store}
}

// changeRoles runs a change of a project's members or roles for the caller. One that
// ends a member's admin right is undone with access.ErrAdminOnly unless the caller
// is an admin too.
func (s *Server) changeRoles(ctx context.Context, scope store.ProjectScope, change func(context.Context) error) error {
	actor := accessActor(ctx)
	held, err := s.heldPermissions(ctx, actor)
	if err != nil {
		return fmt.Errorf("read the caller's permissions: %w", err)
	}
	if access.IsAdmin(actor, held) {
		return change(ctx)
	}
	return s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error {
		return access.KeepAdmins(ctx, s.roleStore(), scope, change)
	})
}

const notOrgMemberMessage = "user is not a member of the project's organization"

type ListMembersInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListMembersOutput struct{ Body PaginatedResponse }

func (s *Server) handleListMembers(ctx context.Context, input *ListMembersInput) (*ListMembersOutput, error) {
	if err := requireProjectWideScope(ctx, "member management"); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	members, err := s.roleStore().ListProjectMembersScoped(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list members", err)
	}
	return &ListMembersOutput{Body: paginatedResult(members, limit, func(m domain.ProjectMemberRole) string { return rowCursor(m.CreatedAt, m.ID) })}, nil
}

type RemoveMemberInput struct {
	UserID string `path:"userID"`
}

func (s *Server) handleRemoveMember(ctx context.Context, input *RemoveMemberInput) (*struct{}, error) {
	if err := requireProjectWideScope(ctx, "member management"); err != nil {
		return nil, err
	}
	userID := input.UserID
	projectID := projectIDFromContext(ctx)
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	// A failed read aborts the request transaction, so its error is the answer:
	// the removal after it could only report the abort.
	memberRole, err := s.roleStore().GetMemberRoleScoped(ctx, scope, userID)
	if err != nil {
		return nil, internalError("failed to get member", err)
	}
	err = s.changeRoles(ctx, scope, func(ctx context.Context) error {
		return s.roles().Remove(ctx, projectID, userID)
	})
	if err != nil {
		if errors.Is(err, access.ErrAdminOnly) {
			return nil, huma.Error403Forbidden(access.AdminOnlyReason)
		}
		if errors.Is(err, access.ErrLastAdmin) {
			return nil, huma.Error409Conflict(access.LastAdminReason)
		}
		if errors.Is(err, store.ErrMemberNotFound) {
			return nil, huma.Error404NotFound("member not found")
		}
		return nil, internalError("failed to remove member", err)
	}
	s.invalidatePermissionCacheForUser(ctx, projectID, userID)
	slog.Info("member removed", fieldUserID, userID, "actor", actorFromContext(ctx), fieldProjectID, projectID)
	resourceID := userID
	roleID := ""
	if memberRole != nil && memberRole.RoleID != "" {
		roleID = memberRole.RoleID
		resourceID = memberRole.RoleID
	}
	s.emitAuditEvent(ctx, domain.AuditActionPermissionRevoked, "role", resourceID, map[string]any{fieldUserID: userID, fieldProjectID: projectID, "role_id": roleID})
	return noBody[struct{}]()
}

// System Roles.
type (
	SeedSystemRolesInput  struct{}
	SeedSystemRolesOutput struct{ Body []domain.ProjectRole }
)

func (s *Server) handleSeedSystemRoles(ctx context.Context, _ *SeedSystemRolesInput) (*SeedSystemRolesOutput, error) {
	if err := requireProjectWideScope(ctx, "role management"); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := s.roleStore().SeedProjectSystemRoles(ctx, projectID); err != nil {
		return nil, internalError("failed to seed system roles", err)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	roles, err := s.roleStore().ListProjectRolesScoped(ctx, scope, 100, nil)
	if err != nil {
		return nil, internalError("failed to list roles after seeding", err)
	}
	roleNames := make([]string, 0, len(roles))
	for i := range roles {
		r := &roles[i]
		if r.IsSystem {
			roleNames = append(roleNames, r.Name)
		}
	}
	s.emitAuditEvent(ctx, domain.AuditActionRoleSystemSeeded, "role", projectID, map[string]any{
		fieldProjectID:   projectID,
		"system_roles":   roleNames,
		"roles_returned": len(roles),
	})
	return &SeedSystemRolesOutput{Body: roles}, nil
}

// Resource Policies.
type createResourcePolicyRequest struct {
	ProjectID    string   `json:"project_id" validate:"required"`
	ResourceType string   `json:"resource_type" validate:"required"`
	ResourceID   string   `json:"resource_id" validate:"required"`
	UserID       string   `json:"user_id" validate:"required"`
	Actions      []string `json:"actions" validate:"required,min=1"`
}
type (
	CreateResourcePolicyInput  struct{ Body createResourcePolicyRequest }
	CreateResourcePolicyOutput struct{ Body *domain.ResourcePolicy }
)

func (s *Server) handleCreateResourcePolicy(ctx context.Context, input *CreateResourcePolicyInput) (*CreateResourcePolicyOutput, error) {
	if err := requireProjectWideScope(ctx, "resource policies"); err != nil {
		return nil, err
	}
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	for _, action := range req.Actions {
		if !domain.ValidScopes[action] {
			return nil, huma.Error400BadRequest("invalid action: " + action)
		}
	}
	if err := s.validateCallerCanGrantPermissions(ctx, req.Actions); err != nil {
		return nil, err
	}
	policy := &domain.ResourcePolicy{ProjectID: req.ProjectID, ResourceType: req.ResourceType, ResourceID: req.ResourceID, UserID: req.UserID, Actions: req.Actions}
	if err := s.policyStore().CreateResourcePolicy(ctx, policy); err != nil {
		return nil, internalError("failed to create resource policy", err)
	}
	s.invalidatePermissionCacheForUser(ctx, req.ProjectID, req.UserID)
	s.emitAuditEvent(ctx, domain.AuditActionResourcePolicyCreated, "resource_policy", policy.ID, map[string]any{fieldResourceType: req.ResourceType, "resource_id": req.ResourceID, fieldUserID: req.UserID, "actions": req.Actions})
	return &CreateResourcePolicyOutput{Body: policy}, nil
}

type ListResourcePoliciesInput struct {
	ResourceType string `query:"resource_type"`
	ResourceID   string `query:"resource_id"`
	Limit        string `query:"limit"`
	Cursor       string `query:"cursor"`
}
type ListResourcePoliciesOutput struct{ Body PaginatedResponse }

func (s *Server) handleListResourcePolicies(ctx context.Context, input *ListResourcePoliciesInput) (*ListResourcePoliciesOutput, error) {
	if err := requireProjectWideScope(ctx, "resource policies"); err != nil {
		return nil, err
	}
	if input.ResourceType == "" || input.ResourceID == "" {
		return nil, huma.Error400BadRequest("resource_type and resource_id are required")
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	policies, err := s.policyStore().ListResourcePoliciesScoped(ctx, scope, input.ResourceType, input.ResourceID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list resource policies", err)
	}
	return &ListResourcePoliciesOutput{Body: paginatedResult(policies, limit, func(p domain.ResourcePolicy) string { return rowCursor(p.CreatedAt, p.ID) })}, nil
}

type DeleteResourcePolicyInput struct {
	PolicyID string `path:"policyID"`
}

func (s *Server) handleDeleteResourcePolicy(ctx context.Context, input *DeleteResourcePolicyInput) (*struct{}, error) {
	if err := requireProjectWideScope(ctx, "resource policies"); err != nil {
		return nil, err
	}
	projectID, userID, err := s.policyStore().DeleteResourcePolicy(ctx, projectIDFromContext(ctx), input.PolicyID)
	if err != nil {
		if errors.Is(err, store.ErrResourcePolicyNotFound) {
			return nil, huma.Error404NotFound("resource policy not found")
		}
		return nil, internalError("failed to delete resource policy", err)
	}
	if projectID != "" && userID != "" {
		s.invalidatePermissionCacheForUser(ctx, projectID, userID)
	}
	slog.Info("resource policy deleted", "policy_id", input.PolicyID, "actor", actorFromContext(ctx), "affected_user", userID, fieldProjectID, projectID)
	s.emitAuditEvent(ctx, domain.AuditActionResourcePolicyDeleted, "resource_policy", input.PolicyID, map[string]any{"affected_user": userID})
	return noBody[struct{}]()
}

type createTagPolicyRequest struct {
	ProjectID    string   `json:"project_id" validate:"required"`
	ResourceType string   `json:"resource_type" validate:"required"`
	UserID       string   `json:"user_id" validate:"required"`
	TagKey       string   `json:"tag_key" validate:"required"`
	TagValue     string   `json:"tag_value,omitempty"`
	Actions      []string `json:"actions" validate:"required,min=1"`
}
type (
	CreateTagPolicyInput  struct{ Body createTagPolicyRequest }
	CreateTagPolicyOutput struct{ Body *domain.TagPolicy }
)

func (s *Server) handleCreateTagPolicy(ctx context.Context, input *CreateTagPolicyInput) (*CreateTagPolicyOutput, error) {
	if err := requireProjectWideScope(ctx, "tag policies"); err != nil {
		return nil, err
	}
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := validateTags(map[string]string{req.TagKey: req.TagValue}); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	for _, action := range req.Actions {
		if !domain.ValidScopes[action] {
			return nil, huma.Error400BadRequest("invalid action: " + action)
		}
	}
	if err := s.validateCallerCanGrantPermissions(ctx, req.Actions); err != nil {
		return nil, err
	}
	policy := &domain.TagPolicy{ProjectID: req.ProjectID, ResourceType: req.ResourceType, UserID: req.UserID, TagKey: req.TagKey, TagValue: req.TagValue, Actions: req.Actions}
	if err := s.policyStore().CreateTagPolicy(ctx, policy); err != nil {
		return nil, internalError("failed to create tag policy", err)
	}
	s.invalidatePermissionCacheForUser(ctx, req.ProjectID, req.UserID)
	s.emitAuditEvent(ctx, domain.AuditActionTagPolicyCreated, "tag_policy", policy.ID, map[string]any{"tag_key": req.TagKey, "tag_value": req.TagValue, fieldResourceType: req.ResourceType, fieldUserID: req.UserID, "actions": req.Actions})
	return &CreateTagPolicyOutput{Body: policy}, nil
}

type ListTagPoliciesInput struct {
	ResourceType string `query:"resource_type"`
	UserID       string `query:"user_id"`
	Limit        string `query:"limit"`
	Cursor       string `query:"cursor"`
}
type ListTagPoliciesOutput struct{ Body PaginatedResponse }

func (s *Server) handleListTagPolicies(ctx context.Context, input *ListTagPoliciesInput) (*ListTagPoliciesOutput, error) {
	if err := requireProjectWideScope(ctx, "tag policies"); err != nil {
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
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	policies, err := s.policyStore().ListTagPoliciesScoped(ctx, scope, input.ResourceType, input.UserID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list tag policies", err)
	}
	return &ListTagPoliciesOutput{Body: paginatedResult(policies, limit, func(p domain.TagPolicy) string { return rowCursor(p.CreatedAt, p.ID) })}, nil
}

type DeleteTagPolicyInput struct {
	PolicyID string `path:"policyID"`
}

func (s *Server) handleDeleteTagPolicy(ctx context.Context, input *DeleteTagPolicyInput) (*struct{}, error) {
	if err := requireProjectWideScope(ctx, "tag policies"); err != nil {
		return nil, err
	}
	projectID, userID, err := s.policyStore().DeleteTagPolicy(ctx, projectIDFromContext(ctx), input.PolicyID)
	if err != nil {
		if errors.Is(err, store.ErrTagPolicyNotFound) {
			return nil, huma.Error404NotFound("tag policy not found")
		}
		return nil, internalError("failed to delete tag policy", err)
	}
	if projectID != "" && userID != "" {
		s.invalidatePermissionCacheForUser(ctx, projectID, userID)
	}
	s.emitAuditEvent(ctx, domain.AuditActionTagPolicyDeleted, "tag_policy", input.PolicyID, nil)
	return noBody[struct{}]()
}

type ListAuditEventsInput struct {
	ActorID      string `query:"actor_id"`
	ResourceType string `query:"resource_type"`
	ResourceID   string `query:"resource_id"`
	Order        string `query:"order"`
	From         string `query:"from"`
	To           string `query:"to"`
	Limit        string `query:"limit"`
	Cursor       string `query:"cursor"`
}
type ListAuditEventsOutput struct{ Body PaginatedResponse }

func (s *Server) handleListAuditEvents(ctx context.Context, input *ListAuditEventsInput) (*ListAuditEventsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := requireProjectWideAuditAccess(ctx); err != nil {
		return nil, err
	}

	ascending, err := parseAuditEventOrder(input.Order)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	from, to, err := parseAuditListWindow(input.From, input.To)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	events, err := s.auditStore().ListAuditEventsScoped(ctx, scope, input.ActorID, input.ResourceType, input.ResourceID, limit+1, cursor, from, to, ascending)
	if err != nil {
		return nil, internalError("failed to list audit events", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionAuditListRead, "audit", projectID, map[string]any{
		fieldCount:     len(events),
		"filter_actor": input.ActorID,
		"filter_rtype": input.ResourceType,
		"filter_rid":   input.ResourceID,
	})
	return &ListAuditEventsOutput{Body: paginatedResult(events, limit, func(ev domain.AuditEvent) string { return rowCursor(ev.CreatedAt, ev.ID) })}, nil
}

// parseAuditListWindow reads the window of an audit listing: 90 days at most,
// ending now unless the request says otherwise.
func parseAuditListWindow(fromParam, toParam string) (from, to *time.Time, err error) {
	if from, err = parseAuditTime(fieldFrom, fromParam); err != nil {
		return nil, nil, err
	}
	if to, err = parseAuditTime("to", toParam); err != nil {
		return nil, nil, err
	}
	const maxListWindow = 90 * 24 * time.Hour
	now := time.Now().UTC()
	if to == nil {
		to = &now
	}
	if from == nil {
		defaultFrom := to.Add(-maxListWindow)
		from = &defaultFrom
	}
	if from.After(*to) {
		return nil, nil, huma.Error400BadRequest("from must be <= to")
	}
	if to.Sub(*from) > maxListWindow {
		return nil, nil, huma.Error400BadRequest("time window must not exceed 90 days")
	}
	return from, to, nil
}

// parseAuditTime is nil for a bound the request leaves out.
func parseAuditTime(name, value string) (*time.Time, error) {
	if value == "" {
		return nil, nil //nolint:nilnil // an absent bound is not an error
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, huma.Error400BadRequest(name + " must be a valid RFC3339 timestamp")
	}
	return &parsed, nil
}

func parseAuditEventOrder(order string) (bool, error) {
	switch order {
	case "asc":
		return true, nil
	case "", "desc":
		return false, nil
	default:
		return false, huma.Error400BadRequest("order must be one of: asc, desc")
	}
}

// VerifyAuditChainInput selects between a full scan from the chain head
// and an incremental re-check from the last stored checkpoint. The
// default (incremental=false) preserves the existing endpoint semantics.
type VerifyAuditChainInput struct {
	Incremental bool `query:"incremental"`
}

type VerifyAuditChainOutput struct {
	Body *domain.AuditChainVerification
}

func (s *Server) handleVerifyAuditChain(ctx context.Context, input *VerifyAuditChainInput) (*VerifyAuditChainOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := requireProjectWideAuditAccess(ctx); err != nil {
		return nil, err
	}

	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	result, err := record.New(s.auditStore()).Verify(ctx, scope, input != nil && input.Incremental)
	if s.metrics != nil && s.metrics.AuditChainVerifyTotal != nil {
		s.metrics.AuditChainVerifyTotal.Add(ctx, 1)
	}
	if err != nil {
		slog.Error("failed to verify audit chain", fieldProjectID, projectID, fieldError, err)
		s.countAuditChainFailure(ctx, "verifier_error")
		return nil, internalError("failed to verify audit chain", err)
	}
	if !result.Valid {
		s.countAuditChainFailure(ctx, "chain_broken")
	}

	s.emitAuditEvent(ctx, domain.AuditActionAuditChainVerified, "audit", projectID, map[string]any{
		"valid":          result.Valid,
		"events_checked": result.EventsChecked,
		"incremental":    result.Incremental,
	})

	return &VerifyAuditChainOutput{Body: result}, nil
}

func (s *Server) countAuditChainFailure(ctx context.Context, reason string) {
	if s.metrics != nil && s.metrics.AuditChainVerifyFailed != nil {
		s.metrics.AuditChainVerifyFailed.Add(ctx, 1, metric.WithAttributes(attribute.String(fieldReason, reason)))
	}
}
