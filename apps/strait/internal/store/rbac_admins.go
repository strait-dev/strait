package store

import (
	"context"
	"errors"
	"fmt"
)

// ErrLastAdmin refuses a change that would leave a project with no admin.
var ErrLastAdmin = errors.New("project would be left with no admin")

// keepOneAdmin runs change and rolls it back when the project had an admin
// before it and has none after it. An admin is a member whose role, or a parent
// of it, grants the wildcard permission. The lock makes concurrent changes to
// one project's members and roles take turns, so two of them cannot each remove
// "the other" admin.
func (q *Queries) keepOneAdmin(ctx context.Context, projectID string, change func(ctx context.Context, q *Queries) error) error {
	q = q.boundTo(projectID)
	return q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if _, err := q.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "project_admins:"+projectID); err != nil {
			return fmt.Errorf("lock project admins: %w", err)
		}
		had, err := q.hasProjectAdmin(ctx, projectID)
		if err != nil {
			return err
		}
		if err := change(ctx, q); err != nil {
			return err
		}
		if !had {
			return nil
		}
		has, err := q.hasProjectAdmin(ctx, projectID)
		if err != nil {
			return err
		}
		if !has {
			return ErrLastAdmin
		}
		return nil
	})
}

func (q *Queries) hasProjectAdmin(ctx context.Context, projectID string) (bool, error) {
	var has bool
	err := q.db.QueryRow(ctx, `
		WITH RECURSIVE held AS (
			SELECT r.parent_role_id, r.permissions, 1 AS depth
			FROM project_member_roles m
			JOIN project_roles r ON r.id = m.role_id AND r.project_id = m.project_id
			WHERE m.project_id = $1
			UNION ALL
			SELECT p.parent_role_id, p.permissions, h.depth + 1
			FROM held h
			JOIN project_roles p ON p.id = h.parent_role_id AND p.project_id = $1
			WHERE h.depth < $2
		)
		SELECT EXISTS (SELECT 1 FROM held WHERE '*' = ANY(permissions)) AS has_admin`,
		projectID, maxRoleInheritanceDepth,
	).Scan(&has)
	if err != nil {
		return false, fmt.Errorf("check project admins: %w", err)
	}
	return has, nil
}
