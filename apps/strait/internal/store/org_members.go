package store

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel"
)

// ErrNotOrgMember means a user was given a role in a project of an
// organization they are not a member of.
var ErrNotOrgMember = errors.New("user is not a member of the project's organization")

// AddOrgMember records that a user belongs to an organization.
func (q *Queries) AddOrgMember(ctx context.Context, org OrgScope, userID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AddOrgMember")
	defer span.End()

	if _, err := bindOrgScope(org); err != nil {
		return fmt.Errorf("add organization member: %w", err)
	}
	orgID, err := q.ensureOrganization(ctx, org.OrgID())
	if err != nil {
		return fmt.Errorf("add organization member: %w", err)
	}
	if _, err := q.db.Exec(ctx,
		`INSERT INTO org_members (org_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		orgID, userID,
	); err != nil {
		return fmt.Errorf("add organization member: %w", err)
	}
	return nil
}

// RemoveOrgMember ends a user's membership and, in the same transaction, every
// role and resource grant they hold in the organization's projects.
func (q *Queries) RemoveOrgMember(ctx context.Context, org OrgScope, userID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RemoveOrgMember")
	defer span.End()

	if _, err := bindOrgScope(org); err != nil {
		return fmt.Errorf("remove organization member: %w", err)
	}
	statements := []string{
		`DELETE FROM project_member_roles WHERE user_id = $2 AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM resource_policies WHERE user_id = $2 AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM tag_policies WHERE user_id = $2 AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM org_members WHERE org_id = org_id_of($1) AND user_id = $2`,
	}
	err := q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		// The rows span the organization's projects, so no single project
		// context applies.
		return q.inProjectContext(ctx, "", func() error {
			for _, statement := range statements {
				if _, err := q.db.Exec(ctx, statement, org.OrgID(), userID); err != nil {
					return err
				}
			}
			return nil
		})
	})
	if err != nil {
		return fmt.Errorf("remove organization member: %w", err)
	}
	return nil
}

// requireOrgMember refuses a user outside the organization of a project. A
// project in no organization has no membership to check.
func (q *Queries) requireOrgMember(ctx context.Context, projectID, userID string) error {
	var outsider bool
	err := q.db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM projects p
			WHERE p.id = $1
			  AND p.org_id IS NOT NULL
			  AND NOT EXISTS (SELECT 1 FROM org_members m WHERE m.org_id = p.org_id AND m.user_id = $2)
		)`, projectID, userID,
	).Scan(&outsider)
	if err != nil {
		return fmt.Errorf("check organization membership: %w", err)
	}
	if outsider {
		return ErrNotOrgMember
	}
	return nil
}
