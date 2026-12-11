package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrNotOrgMember means a user was given a role in a project of an
// organization they are not a member of.
var ErrNotOrgMember = errors.New("user is not a member of the project's organization")

// AddOrgMember records that a user belongs to an organization, and with which
// organization role. Adding a member again changes the role.
func (q *Queries) AddOrgMember(ctx context.Context, org OrgScope, userID string, role domain.OrgRole) error {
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
		`INSERT INTO org_members (org_id, user_id, role) VALUES ($1, $2, $3)
		 ON CONFLICT (org_id, user_id) DO UPDATE SET role = EXCLUDED.role`,
		orgID, userID, string(role),
	); err != nil {
		return fmt.Errorf("add organization member: %w", err)
	}
	return nil
}

// RemoveOrgMember ends a user's membership and, in the same transaction, every
// role and resource grant they hold in the organization's projects. The removal
// is remembered even when the user was not recorded as a member yet. The rule
// that a project keeps one admin does not hold back an offboarding: an
// organization owner can grant themselves a role again.
func (q *Queries) RemoveOrgMember(ctx context.Context, org OrgScope, userID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RemoveOrgMember")
	defer span.End()

	if _, err := bindOrgScope(org); err != nil {
		return fmt.Errorf("remove organization member: %w", err)
	}
	err := q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		// The rows span the organization's projects, so no single project
		// scope applies.
		return q.inPlatformScope(ctx, func() error {
			if _, err := q.ensureOrganization(ctx, org.OrgID()); err != nil {
				return err
			}
			return q.removeOrgMembers(ctx, org.OrgID(), []string{userID})
		})
	})
	if err != nil {
		return fmt.Errorf("remove organization member: %w", err)
	}
	return nil
}

// SyncOrgMembers makes the organization's members exactly the given list, in
// one transaction: it adds, changes roles, and removes everyone else as
// RemoveOrgMember does. It returns the users it removed. Applying the same list
// again changes nothing.
//
//nolint:gocognit // One transaction that makes the member list match.
func (q *Queries) SyncOrgMembers(ctx context.Context, org OrgScope, members []domain.OrgMember) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SyncOrgMembers")
	defer span.End()

	if _, err := bindOrgScope(org); err != nil {
		return nil, fmt.Errorf("sync organization members: %w", err)
	}
	userIDs := make([]string, len(members))
	roles := make([]string, len(members))
	for i, member := range members {
		userIDs[i], roles[i] = member.UserID, string(member.Role)
	}

	var removed []string
	err := q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		return q.inPlatformScope(ctx, func() error {
			orgID, err := q.ensureOrganization(ctx, org.OrgID())
			if err != nil {
				return err
			}
			// Two syncs of one organization apply one after the other.
			if _, err := q.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('org_members:' || $1))`, org.OrgID()); err != nil {
				return fmt.Errorf("lock organization: %w", err)
			}
			rows, err := q.db.Query(ctx,
				`SELECT user_id FROM org_members WHERE org_id = $1 AND user_id <> ALL($2::text[]) ORDER BY user_id`,
				orgID, userIDs)
			if err != nil {
				return fmt.Errorf("list departed members: %w", err)
			}
			removed, err = pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return fmt.Errorf("read departed members: %w", err)
			}
			if err := q.removeOrgMembers(ctx, org.OrgID(), removed); err != nil {
				return err
			}
			if _, err := q.db.Exec(ctx, `
				INSERT INTO org_members (org_id, user_id, role)
				SELECT $1, m.user_id, m.role FROM unnest($2::text[], $3::text[]) AS m(user_id, role)
				ON CONFLICT (org_id, user_id) DO UPDATE SET role = EXCLUDED.role`,
				orgID, userIDs, roles,
			); err != nil {
				return fmt.Errorf("write members: %w", err)
			}
			return nil
		})
	})
	if err != nil {
		return nil, fmt.Errorf("sync organization members: %w", err)
	}
	return removed, nil
}

// removeOrgMembers deletes users from one organization and everything they hold
// in its projects, and records that they were removed. The caller runs it in a
// transaction in the platform scope, after the organization exists.
func (q *Queries) removeOrgMembers(ctx context.Context, orgRef string, userIDs []string) error {
	if len(userIDs) == 0 {
		return nil
	}
	for _, statement := range []string{
		`DELETE FROM project_member_roles WHERE user_id = ANY($2::text[]) AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM resource_policies WHERE user_id = ANY($2::text[]) AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM tag_policies WHERE user_id = ANY($2::text[]) AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM org_members WHERE org_id = org_id_of($1) AND user_id = ANY($2::text[])`,
		`INSERT INTO org_former_members (org_id, user_id)
		 SELECT org_id_of($1), u.user_id FROM unnest($2::text[]) AS u(user_id)
		 ON CONFLICT (org_id, user_id) DO UPDATE SET removed_at = now()`,
	} {
		if _, err := q.db.Exec(ctx, statement, orgRef, userIDs); err != nil {
			return err
		}
	}
	return nil
}

// GetOrgMembership returns what a user is in the organization of a project.
func (q *Queries) GetOrgMembership(ctx context.Context, scope ProjectScope, userID string) (domain.OrgMembership, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOrgMembership")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.OrgMembership{}, fmt.Errorf("get organization membership: %w", err)
	}
	var membership domain.OrgMembership
	var role string
	err = q.db.QueryRow(ctx, `
		SELECT COALESCE(org_ref_of(p.org_id), ''), COALESCE(m.role, '')
		FROM projects p
		LEFT JOIN org_members m ON m.org_id = p.org_id AND m.user_id = $2
		WHERE p.id = $1 AND p.deleted_at IS NULL`, projectID, userID,
	).Scan(&membership.OrgID, &role)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.OrgMembership{}, ErrProjectNotFound
	}
	if err != nil {
		return domain.OrgMembership{}, fmt.Errorf("get organization membership: %w", err)
	}
	membership.Role = domain.OrgRole(role)
	return membership, nil
}

// HasOrgMembershipRecord reports whether a user is, or was, a member of the
// organization of a project. A project in no organization has no members.
func (q *Queries) HasOrgMembershipRecord(ctx context.Context, scope ProjectScope, userID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HasOrgMembershipRecord")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("check organization membership record: %w", err)
	}
	var recorded bool
	if err := q.db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM projects p
			WHERE p.id = $1
			  AND (EXISTS (SELECT 1 FROM org_members m WHERE m.org_id = p.org_id AND m.user_id = $2)
			    OR EXISTS (SELECT 1 FROM org_former_members f WHERE f.org_id = p.org_id AND f.user_id = $2))
		)`, projectID, userID,
	).Scan(&recorded); err != nil {
		return false, fmt.Errorf("check organization membership record: %w", err)
	}
	return recorded, nil
}

// GetOrgRole returns a user's role in an organization, and an empty role when
// they are not a member of it.
func (q *Queries) GetOrgRole(ctx context.Context, org OrgScope, userID string) (domain.OrgRole, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOrgRole")
	defer span.End()

	if _, err := bindOrgScope(org); err != nil {
		return "", fmt.Errorf("get organization role: %w", err)
	}
	var role string
	err := q.db.QueryRow(ctx,
		`SELECT role FROM org_members WHERE org_id = org_id_of($1) AND user_id = $2`,
		org.OrgID(), userID,
	).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get organization role: %w", err)
	}
	return domain.OrgRole(role), nil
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
