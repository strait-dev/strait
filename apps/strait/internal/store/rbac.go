package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

var (
	ErrRoleNotFound           = errors.New("role not found")
	ErrMemberNotFound         = errors.New("member not found")
	ErrResourcePolicyNotFound = errors.New("resource policy not found")
	ErrTagPolicyNotFound      = errors.New("tag policy not found")
	// ErrRoleParentCycle is returned when a role's parent is the role itself or
	// one of its descendants.
	ErrRoleParentCycle = errors.New("parent role would create a cycle")
)

// maxRoleInheritanceDepth bounds the parent chain a permission lookup follows.
// The API refuses chains this deep when a role is written; the bound in the
// lookup keeps a corrupt chain from looping.
const maxRoleInheritanceDepth = 32

func (q *Queries) CreateProjectRole(ctx context.Context, role *domain.ProjectRole) error {
	q = q.forRecord(ctx, role.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateProjectRole")
	defer span.End()

	if role.ID == "" {
		role.ID = domain.NewIDString()
	}
	if role.ParentRoleID == role.ID {
		return fmt.Errorf("parent role cannot reference itself: %w", ErrRoleParentCycle)
	}
	if role.ParentRoleID != "" {
		if err := q.ensureParentRoleInProject(ctx, role.ParentRoleID, role.ProjectID); err != nil {
			return err
		}
	}

	query := `
		INSERT INTO project_roles (id, project_id, name, description, permissions, parent_role_id, is_system)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING created_at, updated_at`

	err := q.db.QueryRow(ctx, query,
		role.ID, role.ProjectID, role.Name, role.Description, role.Permissions, dbscan.NilIfEmptyString(role.ParentRoleID), role.IsSystem,
	).Scan(&role.CreatedAt, &role.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create project role: %w", err)
	}

	return nil
}

// GetProjectRole returns a role of the scope's project. A role of another
// project is ErrRoleNotFound.
func (q *Queries) GetProjectRole(ctx context.Context, scope ProjectScope, id string) (*domain.ProjectRole, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectRole")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get project role: %w", err)
	}
	query := `
		SELECT id, project_id, name, description, permissions, parent_role_id, is_system, created_at, updated_at
		FROM project_roles
		WHERE id = $1 AND project_id = $2`

	role, err := scanProjectRole(q.db.QueryRow(ctx, query, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRoleNotFound
		}
		return nil, fmt.Errorf("get project role: %w", err)
	}

	return role, nil
}

func (q *Queries) ListProjectRolesScoped(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectRole, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListProjectRolesScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("list project roles: %w", bindErr)
	}

	query := `
		SELECT id, project_id, name, description, permissions, parent_role_id, is_system, created_at, updated_at
		FROM project_roles
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project roles: %w", err)
	}
	defer rows.Close()

	roles := make([]domain.ProjectRole, 0, 8)
	for rows.Next() {
		role, scanErr := scanProjectRole(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list project roles scan: %w", scanErr)
		}
		roles = append(roles, *role)
	}

	return roles, rows.Err()
}

// DeleteProjectRole removes a custom role and the assignments of it. It is
// ErrLastAdmin when that would leave the project with no admin.
func (q *Queries) DeleteProjectRole(ctx context.Context, scope ProjectScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteProjectRole")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete project role: %w", err)
	}
	return q.keepOneAdmin(ctx, projectID, func(ctx context.Context, q *Queries) error {
		query := `DELETE FROM project_roles WHERE id = $1 AND project_id = $2 AND is_system = FALSE`
		tag, err := q.db.Exec(ctx, query, id, projectID)
		if err != nil {
			return fmt.Errorf("delete project role: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrRoleNotFound
		}
		return nil
	})
}

// UpdateProjectRole changes a custom role of the scope's project. It is
// ErrLastAdmin when that would leave the project with no admin.
//
//nolint:gocognit // The role checks, then one update that keeps at least one admin.
func (q *Queries) UpdateProjectRole(ctx context.Context, scope ProjectScope, role *domain.ProjectRole) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateProjectRole")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update project role: %w", err)
	}

	existing, err := q.GetProjectRole(ctx, scope, role.ID)
	if err != nil {
		return err
	}
	if existing.IsSystem {
		return ErrRoleNotFound
	}
	role.ProjectID = existing.ProjectID
	if role.ParentRoleID == role.ID {
		return fmt.Errorf("parent role cannot reference itself: %w", ErrRoleParentCycle)
	}
	if role.ParentRoleID != "" {
		if err := q.ensureParentRoleInProject(ctx, role.ParentRoleID, existing.ProjectID); err != nil {
			return err
		}
		cycle, err := q.wouldCreateRoleCycle(ctx, role.ID, role.ParentRoleID)
		if err != nil {
			return err
		}
		if cycle {
			return ErrRoleParentCycle
		}
	}

	return q.keepOneAdmin(ctx, existing.ProjectID, func(ctx context.Context, q *Queries) error {
		query := `
			UPDATE project_roles
			SET name = $1, description = $2, permissions = $3, parent_role_id = $4, updated_at = NOW()
			WHERE id = $5 AND project_id = $6 AND is_system = FALSE
			RETURNING updated_at`

		err := q.db.QueryRow(ctx, query,
			role.Name, role.Description, role.Permissions, dbscan.NilIfEmptyString(role.ParentRoleID), role.ID, role.ProjectID,
		).Scan(&role.UpdatedAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrRoleNotFound
			}
			return fmt.Errorf("update project role: %w", err)
		}
		return nil
	})
}

// AssignMemberRole assigns (or reassigns) a user to a role in a project.
// On conflict, the existing role is updated. Note: created_at is not
// updated on reassignment; the table lacks an updated_at column.
func (q *Queries) AssignMemberRole(ctx context.Context, m *domain.ProjectMemberRole) error {
	q = q.forRecord(ctx, m.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AssignMemberRole")
	defer span.End()

	if m.ID == "" {
		m.ID = domain.NewIDString()
	}

	query := `
		INSERT INTO project_member_roles (id, project_id, user_id, role_id, granted_by)
		SELECT $1, $2, $3, r.id, $5 FROM project_roles r WHERE r.id = $4 AND r.project_id = $2
		ON CONFLICT (project_id, user_id) DO UPDATE SET role_id = EXCLUDED.role_id, granted_by = EXCLUDED.granted_by
		RETURNING id, created_at`

	// Reassigning keeps the existing row, so the id comes back from the row and the
	// caller sees the stored assignment, not the id it generated.
	return q.keepOneAdmin(ctx, m.ProjectID, func(ctx context.Context, q *Queries) error {
		if err := q.requireOrgMember(ctx, m.ProjectID, m.UserID); err != nil {
			return fmt.Errorf("assign member role: %w", err)
		}
		err := q.db.QueryRow(ctx, query, m.ID, m.ProjectID, m.UserID, m.RoleID, m.GrantedBy).Scan(&m.ID, &m.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("assign member role: %w", ErrRoleNotFound)
		}
		if err != nil {
			return fmt.Errorf("assign member role: %w", err)
		}
		return nil
	})
}

func (q *Queries) GetMemberRoleScoped(ctx context.Context, scope ProjectScope, userID string) (*domain.ProjectMemberRole, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetMemberRoleScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("get member role: %w", bindErr)
	}

	query := `
		SELECT id, project_id, user_id, role_id, granted_by, created_at
		FROM project_member_roles
		WHERE project_id = $1 AND ` + liveProject("$1") + ` AND user_id = $2`

	var m domain.ProjectMemberRole
	var grantedBy *string
	err := q.db.QueryRow(ctx, query, projectID, userID).Scan(
		&m.ID, &m.ProjectID, &m.UserID, &m.RoleID, &grantedBy, &m.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get member role: %w", err)
	}
	if grantedBy != nil {
		m.GrantedBy = *grantedBy
	}

	return &m, nil
}

// RemoveMemberRole ends a member's role in a project and deletes the resource and
// tag policies they hold there, so a later role starts without them. It is
// ErrLastAdmin for the project's only admin.
func (q *Queries) RemoveMemberRole(ctx context.Context, projectID, userID string) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RemoveMemberRole")
	defer span.End()

	return q.keepOneAdmin(ctx, projectID, func(ctx context.Context, q *Queries) error {
		query := `DELETE FROM project_member_roles WHERE project_id = $1 AND user_id = $2`
		tag, err := q.db.Exec(ctx, query, projectID, userID)
		if err != nil {
			return fmt.Errorf("remove member role: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrMemberNotFound
		}
		for _, query := range []string{
			`DELETE FROM resource_policies WHERE project_id = $1 AND user_id = $2`,
			`DELETE FROM tag_policies WHERE project_id = $1 AND user_id = $2`,
		} {
			if _, err := q.db.Exec(ctx, query, projectID, userID); err != nil {
				return fmt.Errorf("remove member policies: %w", err)
			}
		}
		return nil
	})
}

func (q *Queries) ListProjectMembersScoped(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListProjectMembersScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("list project members: %w", bindErr)
	}

	query := `
		SELECT id, project_id, user_id, role_id, granted_by, created_at
		FROM project_member_roles
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project members: %w", err)
	}
	defer rows.Close()

	members := make([]domain.ProjectMemberRole, 0, 16)
	for rows.Next() {
		var m domain.ProjectMemberRole
		var grantedBy *string
		if err := rows.Scan(&m.ID, &m.ProjectID, &m.UserID, &m.RoleID, &grantedBy, &m.CreatedAt); err != nil {
			return nil, fmt.Errorf("list project members scan: %w", err)
		}
		if grantedBy != nil {
			m.GrantedBy = *grantedBy
		}
		members = append(members, m)
	}

	return members, rows.Err()
}

// ListMemberUserIDsByRolesScoped returns the users of the scope's project who
// hold one of the roles: the people whose permissions a change to those roles
// can alter.
func (q *Queries) ListMemberUserIDsByRolesScoped(ctx context.Context, scope ProjectScope, roleIDs []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListMemberUserIDsByRolesScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("list member user ids by roles: %w", bindErr)
	}

	query := `
		SELECT user_id
		FROM project_member_roles
		WHERE project_id = $1 AND ` + liveProject("$1") + ` AND role_id = ANY($2)`

	rows, err := q.db.Query(ctx, query, projectID, roleIDs)
	if err != nil {
		return nil, fmt.Errorf("list member user ids by roles: %w", err)
	}
	defer rows.Close()

	var userIDs []string
	for rows.Next() {
		var userID string
		if err := rows.Scan(&userID); err != nil {
			return nil, fmt.Errorf("list member user ids by roles scan: %w", err)
		}
		userIDs = append(userIDs, userID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list member user ids by roles: %w", err)
	}
	return userIDs, nil
}

// UserHasProjectAccess checks whether a user has any role in the given project.
func (q *Queries) UserHasProjectAccess(ctx context.Context, userID, projectID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UserHasProjectAccess")
	defer span.End()

	var exists bool
	err := q.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM project_member_roles
			WHERE user_id = $1 AND project_id = $2
		)`, userID, projectID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check user project access: %w", err)
	}
	return exists, nil
}

// GetUserPermissions returns the role-based permissions for a user in a project.
// Returns nil if the user has no role assigned. Resource-level policies are
// queried separately via GetResourcePolicies.
func (q *Queries) GetUserPermissionsScoped(ctx context.Context, scope ProjectScope, userID string) ([]string, error) {
	permissions, _, err := q.GetUserPermissionsWithVersionScoped(ctx, scope, userID)
	return permissions, err
}

// memberRoleTreeCTE is the role of the member $2 of the project $1 and the roles
// it inherits from, for a WITH RECURSIVE.
var memberRoleTreeCTE = `role_tree AS (
			SELECT pr.id, pr.project_id, pr.parent_role_id, pr.permissions, pr.cache_version, 1 AS depth
			FROM project_member_roles pmr
			JOIN project_roles pr ON pr.id = pmr.role_id AND pr.project_id = pmr.project_id
			WHERE pmr.project_id = $1 AND ` + liveProject("$1") + ` AND pmr.user_id = $2
			UNION ALL
			SELECT parent.id, parent.project_id, parent.parent_role_id, parent.permissions, parent.cache_version, rt.depth + 1
			FROM project_roles parent
			JOIN role_tree rt ON rt.parent_role_id = parent.id
			WHERE parent.project_id = rt.project_id AND rt.depth < ` + strconv.Itoa(maxRoleInheritanceDepth) + `
		)`

// GetUserPermissionsWithVersion returns role-based permissions with a
// monotonic version derived from the member-role row and inherited roles read
// by the same SQL statement.
func (q *Queries) GetUserPermissionsWithVersionScoped(ctx context.Context, scope ProjectScope, userID string) (permissions []string, version int64, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetUserPermissions")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, 0, fmt.Errorf("get user permissions: %w", bindErr)
	}

	query := `
		WITH RECURSIVE ` + memberRoleTreeCTE + `,
		version_source AS (
			SELECT pmr.cache_version
			FROM project_member_roles pmr
			WHERE pmr.project_id = $1 AND pmr.user_id = $2
			UNION ALL
			SELECT rt.cache_version FROM role_tree rt
		)
		SELECT permissions, COALESCE((SELECT MAX(cache_version) FROM version_source), 0)
		FROM role_tree`

	rows, err := q.db.Query(ctx, query, projectID, userID)
	if err != nil {
		return nil, 0, fmt.Errorf("get user permissions: %w", err)
	}
	defer rows.Close()

	seen := make(map[string]struct{}, 16)
	permissions = make([]string, 0, 16)
	for rows.Next() {
		var perms []string
		if err := rows.Scan(&perms, &version); err != nil {
			return nil, 0, fmt.Errorf("get user permissions scan: %w", err)
		}
		for _, p := range perms {
			if _, ok := seen[p]; ok {
				continue
			}
			seen[p] = struct{}{}
			permissions = append(permissions, p)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("get user permissions rows: %w", err)
	}
	if len(permissions) == 0 {
		return nil, version, nil
	}
	return permissions, version, nil
}

func (q *Queries) ensureParentRoleInProject(ctx context.Context, parentRoleID, projectID string) error {
	var exists bool
	if err := q.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM project_roles
			WHERE id = $1 AND project_id = $2
		)`, parentRoleID, projectID).Scan(&exists); err != nil {
		return fmt.Errorf("check parent role project: %w", err)
	}
	if !exists {
		return fmt.Errorf("parent role must belong to the same project: %w", ErrRoleNotFound)
	}
	return nil
}

func (q *Queries) CreateResourcePolicy(ctx context.Context, p *domain.ResourcePolicy) error {
	q = q.forRecord(ctx, p.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateResourcePolicy")
	defer span.End()

	if p.ID == "" {
		p.ID = domain.NewIDString()
	}

	query := `
		INSERT INTO resource_policies (id, project_id, resource_type, resource_id, user_id, actions)
		VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (project_id, resource_type, resource_id, user_id) DO UPDATE SET actions = EXCLUDED.actions
		RETURNING id, created_at`

	// Granting again keeps the stored row, so its id is the one that deletes the policy.
	err := q.db.QueryRow(ctx, query, p.ID, p.ProjectID, p.ResourceType, p.ResourceID, p.UserID, p.Actions).Scan(&p.ID, &p.CreatedAt)
	if err != nil {
		return fmt.Errorf("create resource policy: %w", err)
	}

	return nil
}

func (q *Queries) GetResourcePoliciesScoped(ctx context.Context, scope ProjectScope, resourceType, resourceID, userID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetResourcePoliciesScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("get resource policies: %w", bindErr)
	}

	query := `
		SELECT actions
		FROM resource_policies
		WHERE project_id = $1 AND ` + liveProject("$1") + ` AND resource_type = $2 AND resource_id = $3 AND user_id = $4`

	var actions []string
	err := q.db.QueryRow(ctx, query, projectID, resourceType, resourceID, userID).Scan(&actions)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get resource policies: %w", err)
	}

	return actions, nil
}

func (q *Queries) DeleteResourcePolicy(ctx context.Context, projectID, id string) (deletedProjectID, userID string, err error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteResourcePolicy")
	defer span.End()

	query := `DELETE FROM resource_policies WHERE project_id = $1 AND id = $2 RETURNING project_id, user_id`
	err = q.db.QueryRow(ctx, query, projectID, id).Scan(&deletedProjectID, &userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", "", ErrResourcePolicyNotFound
		}
		return "", "", fmt.Errorf("delete resource policy: %w", err)
	}
	return deletedProjectID, userID, nil
}

func (q *Queries) ListResourcePoliciesScoped(ctx context.Context, scope ProjectScope, resourceType, resourceID string, limit int, cursor *domain.PageCursor) ([]domain.ResourcePolicy, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListResourcePoliciesScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("list resource policies: %w", bindErr)
	}

	query := `
		SELECT id, project_id, resource_type, resource_id, user_id, actions, created_at
		FROM resource_policies
		WHERE project_id = $1 AND ` + liveProject("$1") + ` AND resource_type = $2 AND resource_id = $3`
	args := sqlArgs{projectID, resourceType, resourceID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list resource policies: %w", err)
	}
	defer rows.Close()

	policies := make([]domain.ResourcePolicy, 0, limit)
	for rows.Next() {
		var p domain.ResourcePolicy
		if err := rows.Scan(&p.ID, &p.ProjectID, &p.ResourceType, &p.ResourceID, &p.UserID, &p.Actions, &p.CreatedAt); err != nil {
			return nil, fmt.Errorf("list resource policies scan: %w", err)
		}
		policies = append(policies, p)
	}

	return policies, rows.Err()
}

func (q *Queries) CreateTagPolicy(ctx context.Context, p *domain.TagPolicy) error {
	q = q.forRecord(ctx, p.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateTagPolicy")
	defer span.End()

	if p.ID == "" {
		p.ID = domain.NewIDString()
	}
	query := `
		INSERT INTO tag_policies (id, project_id, resource_type, user_id, tag_key, tag_value, actions)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (project_id, resource_type, user_id, tag_key, tag_value)
		DO UPDATE SET actions = EXCLUDED.actions
		RETURNING id, created_at`
	if err := q.db.QueryRow(ctx, query, p.ID, p.ProjectID, p.ResourceType, p.UserID, p.TagKey, dbscan.NilIfEmptyString(p.TagValue), p.Actions).Scan(&p.ID, &p.CreatedAt); err != nil {
		return fmt.Errorf("create tag policy: %w", err)
	}
	return nil
}

func (q *Queries) ListTagPoliciesScoped(ctx context.Context, scope ProjectScope, resourceType, userID string, limit int, cursor *domain.PageCursor) ([]domain.TagPolicy, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListTagPoliciesScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("list tag policies: %w", bindErr)
	}

	query := `
		SELECT id, project_id, resource_type, user_id, tag_key, tag_value, actions, created_at
		FROM tag_policies
		WHERE project_id = $1 AND ` + liveProject("$1")
	args := sqlArgs{projectID}
	if resourceType != "" {
		query += " AND resource_type = " + args.add(resourceType)
	}
	if userID != "" {
		query += " AND user_id = " + args.add(userID)
	}
	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list tag policies: %w", err)
	}
	defer rows.Close()

	policies := make([]domain.TagPolicy, 0, limit)
	for rows.Next() {
		var p domain.TagPolicy
		var tagValue *string
		if err := rows.Scan(&p.ID, &p.ProjectID, &p.ResourceType, &p.UserID, &p.TagKey, &tagValue, &p.Actions, &p.CreatedAt); err != nil {
			return nil, fmt.Errorf("list tag policies scan: %w", err)
		}
		if tagValue != nil {
			p.TagValue = *tagValue
		}
		policies = append(policies, p)
	}
	return policies, rows.Err()
}

func (q *Queries) DeleteTagPolicy(ctx context.Context, projectID, id string) (deletedProjectID, userID string, err error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteTagPolicy")
	defer span.End()

	query := `DELETE FROM tag_policies WHERE project_id = $1 AND id = $2 RETURNING project_id, user_id`
	err = q.db.QueryRow(ctx, query, projectID, id).Scan(&deletedProjectID, &userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", "", ErrTagPolicyNotFound
		}
		return "", "", fmt.Errorf("delete tag policy: %w", err)
	}
	return deletedProjectID, userID, nil
}

//nolint:cyclop,gocognit,gocyclo // One query and the match of its policies against the tags.
func (q *Queries) GetTagPolicyActionsScoped(ctx context.Context, scope ProjectScope, resourceType, userID string, tags map[string]string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetTagPolicyActionsScoped")
	defer span.End()

	projectID, _, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("get tag policy actions: %w", bindErr)
	}

	query := `
		SELECT tag_key, tag_value, actions
		FROM tag_policies
		WHERE project_id = $1 AND ` + liveProject("$1") + ` AND resource_type = $2 AND user_id = $3`
	rows, err := q.db.Query(ctx, query, projectID, resourceType, userID)
	if err != nil {
		return nil, fmt.Errorf("get tag policy actions: %w", err)
	}
	defer rows.Close()

	seen := make(map[string]struct{}, 8)
	actions := make([]string, 0, 8)
	for rows.Next() {
		var key string
		var val *string
		var policyActions []string
		if err := rows.Scan(&key, &val, &policyActions); err != nil {
			return nil, fmt.Errorf("scan tag policy actions: %w", err)
		}
		tagVal, ok := tags[key]
		if !ok {
			continue
		}
		if val != nil && *val != "" && tagVal != *val {
			continue
		}
		for _, action := range policyActions {
			if _, exists := seen[action]; exists {
				continue
			}
			seen[action] = struct{}{}
			actions = append(actions, action)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get tag policy actions rows: %w", err)
	}
	if len(actions) == 0 {
		return nil, nil
	}
	return actions, nil
}

func (q *Queries) wouldCreateRoleCycle(ctx context.Context, roleID, parentRoleID string) (bool, error) {
	query := `
		WITH RECURSIVE ancestors AS (
			SELECT id, parent_role_id
			FROM project_roles
			WHERE id = $1
			UNION ALL
			SELECT pr.id, pr.parent_role_id
			FROM project_roles pr
			JOIN ancestors a ON a.parent_role_id = pr.id
		)
		SELECT EXISTS(SELECT 1 FROM ancestors WHERE id = $2)`
	var cycle bool
	if err := q.db.QueryRow(ctx, query, parentRoleID, roleID).Scan(&cycle); err != nil {
		return false, fmt.Errorf("check role cycle: %w", err)
	}
	return cycle, nil
}

func scanProjectRole(scanner scanTarget) (*domain.ProjectRole, error) {
	var role domain.ProjectRole
	var description *string
	var parentRoleID *string

	err := scanner.Scan(
		&role.ID, &role.ProjectID, &role.Name, &description,
		&role.Permissions, &parentRoleID, &role.IsSystem, &role.CreatedAt, &role.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	if description != nil {
		role.Description = *description
	}
	if parentRoleID != nil {
		role.ParentRoleID = *parentRoleID
	}
	return &role, nil
}

// SeedProjectSystemRoles idempotently creates the 4 system roles for a project.
func (q *Queries) SeedProjectSystemRoles(ctx context.Context, projectID string) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SeedProjectSystemRoles")
	defer span.End()

	for name, perms := range domain.BuiltInRolePermissions {
		role := &domain.ProjectRole{
			ID:          domain.NewIDString(),
			ProjectID:   projectID,
			Name:        name,
			Description: "System role: " + name,
			Permissions: perms,
			IsSystem:    true,
		}
		query := `
			INSERT INTO project_roles (id, project_id, name, description, permissions, is_system)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (project_id, name) DO NOTHING`
		if _, err := q.db.Exec(ctx, query, role.ID, role.ProjectID, role.Name, role.Description, role.Permissions, role.IsSystem); err != nil {
			return fmt.Errorf("seed system role %s: %w", name, err)
		}
	}

	return nil
}
