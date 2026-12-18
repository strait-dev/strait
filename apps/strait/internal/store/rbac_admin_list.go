package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// LockProjectAdmins returns the users who are an admin of the scope's project: their role, or a
// parent of it, grants the wildcard permission. It takes the lock of keepOneAdmin first, so the
// answer holds until the caller's transaction ends. Call it in a transaction.
func (q *Queries) LockProjectAdmins(ctx context.Context, scope ProjectScope) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockProjectAdmins")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("lock project admins: %w", err)
	}
	if _, err := q.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "project_admins:"+projectID); err != nil {
		return nil, fmt.Errorf("lock project admins: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		WITH RECURSIVE held AS (
			SELECT m.user_id, r.parent_role_id, r.permissions, 1 AS depth
			FROM project_member_roles m
			JOIN project_roles r ON r.id = m.role_id AND r.project_id = m.project_id
			WHERE m.project_id = $1
			UNION ALL
			SELECT h.user_id, p.parent_role_id, p.permissions, h.depth + 1
			FROM held h
			JOIN project_roles p ON p.id = h.parent_role_id AND p.project_id = $1
			WHERE h.depth < $2
		)
		SELECT DISTINCT user_id FROM held WHERE '*' = ANY(permissions)`,
		projectID, maxRoleInheritanceDepth,
	)
	if err != nil {
		return nil, fmt.Errorf("list project admins: %w", err)
	}
	admins, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list project admins: %w", err)
	}
	return admins, nil
}
