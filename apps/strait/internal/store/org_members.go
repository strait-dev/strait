package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrNotOrgMember means a user was given a role in a project of an
// organization they are not a member of.
var ErrNotOrgMember = errors.New("user is not a member of the project's organization")

// ErrOrgMembersOutdated refuses members that were read before what was last applied. Nothing is written.
var ErrOrgMembersOutdated = errors.New("a newer change of the organization's members was applied")

// ErrOrgMembersReadAt refuses a read time that is missing or lies too far ahead of the clock of the database.
var ErrOrgMembersReadAt = errors.New("the time the members were read is missing or in the future")

// orgMembersReadAhead is how far ahead of our clock a read time may lie. A time far in the future would refuse every
// call after it. One inside the limit refuses them for this long at most.
const orgMembersReadAhead = 5 * time.Minute

// AddOrgMember records that a user belongs to an organization, and with which organization role. Adding a member again
// changes the role. readAt is when the caller read the membership in its own database, by the clock of that database.
// It is ErrOrgMembersOutdated when a list, a change or a removal of the user that was read later was applied, and when
// the user was removed at readAt.
func (q *Queries) AddOrgMember(ctx context.Context, org OrgScope, userID string, role domain.OrgRole, readAt time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AddOrgMember")
	defer span.End()

	err := q.changeOrgMembers(ctx, org, readAt, func(ctx context.Context, q *Queries, held heldOrgMembers) error {
		member, removedAt, err := q.readOrgMember(ctx, held, userID)
		if err != nil {
			return err
		}
		removed := !member.is && removedAt != nil && !removedAt.Before(held.readAt)
		if removed || later(held.list, held.readAt) || later(member.readAt, held.readAt) {
			return ErrOrgMembersOutdated
		}
		if _, err := q.db.Exec(ctx,
			`INSERT INTO org_members (org_id, user_id, role, read_at) VALUES ($1, $2, $3, $4)
			 ON CONFLICT (org_id, user_id) DO UPDATE SET role = EXCLUDED.role, read_at = EXCLUDED.read_at`,
			held.orgID, userID, string(role), held.readAt,
		); err != nil {
			return fmt.Errorf("write member: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("add organization member: %w", err)
	}
	return nil
}

// RemoveOrgMember ends a user's membership and, in the same transaction, every role and resource grant they hold in the
// organization's projects. The removal is remembered even when the user was not recorded as a member yet. The rule that
// a project keeps one admin does not hold back an offboarding: an organization owner can grant themselves a role again.
// readAt is when the caller read the membership, as for AddOrgMember. It is ErrOrgMembersOutdated for a member that a
// later read still has.
func (q *Queries) RemoveOrgMember(ctx context.Context, org OrgScope, userID string, readAt time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RemoveOrgMember")
	defer span.End()

	err := q.changeOrgMembers(ctx, org, readAt, func(ctx context.Context, q *Queries, held heldOrgMembers) error {
		member, _, err := q.readOrgMember(ctx, held, userID)
		if err != nil {
			return err
		}
		if member.is && (later(held.list, held.readAt) || later(member.readAt, held.readAt)) {
			return ErrOrgMembersOutdated
		}
		return q.removeOrgMembers(ctx, org.OrgID(), []string{userID}, held.readAt)
	})
	if err != nil {
		return fmt.Errorf("remove organization member: %w", err)
	}
	return nil
}

// SyncOrgMembers makes the organization's members exactly the given list, in one transaction: it adds, changes roles,
// and removes everyone else as RemoveOrgMember does. It returns the users it removed. Applying the same list again
// changes nothing. readAt is when the caller read the list, as for AddOrgMember. It is ErrOrgMembersOutdated when
// anything that was read later was applied, and when the list has a user that was removed at readAt.
func (q *Queries) SyncOrgMembers(ctx context.Context, org OrgScope, members []domain.OrgMember, readAt time.Time) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SyncOrgMembers")
	defer span.End()

	userIDs := make([]string, len(members))
	roles := make([]string, len(members))
	for i, member := range members {
		userIDs[i], roles[i] = member.UserID, string(member.Role)
	}

	var removed []string
	err := q.changeOrgMembers(ctx, org, readAt, func(ctx context.Context, q *Queries, held heldOrgMembers) (err error) {
		if later(held.last, held.readAt) {
			return ErrOrgMembersOutdated
		}
		if removed, err = q.listDepartedMembers(ctx, held, userIDs); err != nil {
			return err
		}
		if err := q.removeOrgMembers(ctx, org.OrgID(), removed, held.readAt); err != nil {
			return err
		}
		if _, err := q.db.Exec(ctx, `
			INSERT INTO org_members (org_id, user_id, role, read_at)
			SELECT $1, m.user_id, m.role, $4 FROM unnest($2::text[], $3::text[]) AS m(user_id, role)
			ON CONFLICT (org_id, user_id) DO UPDATE SET role = EXCLUDED.role, read_at = EXCLUDED.read_at
			WHERE org_members.role <> EXCLUDED.role`,
			held.orgID, userIDs, roles, held.readAt,
		); err != nil {
			return fmt.Errorf("write members: %w", err)
		}
		if _, err := q.db.Exec(ctx, `UPDATE organizations SET members_list_read_at = $2 WHERE id = $1`, held.orgID, held.readAt); err != nil {
			return fmt.Errorf("keep the read time of the list: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("sync organization members: %w", err)
	}
	return removed, nil
}

// listDepartedMembers returns the members that the list leaves out. It is ErrOrgMembersOutdated when the list has
// somebody who was removed at the time it was read: the removal wins.
func (q *Queries) listDepartedMembers(ctx context.Context, held heldOrgMembers, userIDs []string) ([]string, error) {
	var removedSince bool
	if err := q.db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM org_former_members f
			WHERE f.org_id = $1 AND f.user_id = ANY($2::text[]) AND f.read_at >= $3
			  AND NOT EXISTS (SELECT 1 FROM org_members m WHERE m.org_id = f.org_id AND m.user_id = f.user_id)
		)`, held.orgID, userIDs, held.readAt,
	).Scan(&removedSince); err != nil {
		return nil, fmt.Errorf("read removed members: %w", err)
	}
	if removedSince {
		return nil, ErrOrgMembersOutdated
	}
	rows, err := q.db.Query(ctx,
		`SELECT user_id FROM org_members WHERE org_id = $1 AND user_id <> ALL($2::text[]) ORDER BY user_id`,
		held.orgID, userIDs)
	if err != nil {
		return nil, fmt.Errorf("list departed members: %w", err)
	}
	departed, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("read departed members: %w", err)
	}
	return departed, nil
}

// heldOrgMembers is an organization whose members the transaction holds the lock of.
type heldOrgMembers struct {
	orgID string
	// readAt is when the caller read what it applies.
	readAt time.Time
	// last is the newest read time that was applied, and list that of the newest whole list.
	last, list *time.Time
}

// orgMember is what Strait holds of one user in an organization. readAt is when their own row was last read.
type orgMember struct {
	is     bool
	readAt *time.Time
}

// later reports whether an applied read is newer than at. What was applied before read times were kept has none.
func later(applied *time.Time, at time.Time) bool { return applied != nil && applied.After(at) }

// changeOrgMembers runs change while it holds the members of the organization, so the changes of one organization apply
// one after the other, and keeps readAt when change succeeds.
func (q *Queries) changeOrgMembers(ctx context.Context, org OrgScope, readAt time.Time, change func(ctx context.Context, q *Queries, held heldOrgMembers) error) error {
	if _, err := bindOrgScope(org); err != nil {
		return err
	}
	if readAt.IsZero() {
		return ErrOrgMembersReadAt
	}
	return q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		// The rows span the organization's projects, so no single project scope applies.
		return q.inPlatformScope(ctx, func() error {
			held, err := q.holdOrgMembers(ctx, org.OrgID(), readAt)
			if err != nil {
				return err
			}
			if err := change(ctx, q, held); err != nil {
				return err
			}
			if _, err := q.db.Exec(ctx,
				`UPDATE organizations SET members_read_at = $2 WHERE id = $1 AND (members_read_at IS NULL OR members_read_at < $2)`,
				held.orgID, held.readAt,
			); err != nil {
				return fmt.Errorf("keep the read time of the members: %w", err)
			}
			return nil
		})
	})
}

// holdOrgMembers takes the lock of the members until the transaction ends, and reads what was last applied. Read times
// are compared with each other only. Our clock decides nothing but whether readAt is too far ahead.
func (q *Queries) holdOrgMembers(ctx context.Context, orgRef string, readAt time.Time) (heldOrgMembers, error) {
	orgID, err := q.ensureOrganization(ctx, orgRef)
	if err != nil {
		return heldOrgMembers{}, err
	}
	if _, err := q.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('org_members:' || $1))`, orgRef); err != nil {
		return heldOrgMembers{}, fmt.Errorf("lock organization: %w", err)
	}
	// The column keeps microseconds.
	held := heldOrgMembers{orgID: orgID, readAt: readAt.UTC().Truncate(time.Microsecond)}
	var now time.Time
	if err := q.db.QueryRow(ctx,
		`SELECT members_read_at, members_list_read_at, clock_timestamp() FROM organizations WHERE id = $1`, orgID,
	).Scan(&held.last, &held.list, &now); err != nil {
		return heldOrgMembers{}, fmt.Errorf("read the last change of the members: %w", err)
	}
	if held.readAt.After(now.Add(orgMembersReadAhead)) {
		return heldOrgMembers{}, ErrOrgMembersReadAt
	}
	return held, nil
}

// readOrgMember returns the membership of a user, and when the removal of a former member was read.
func (q *Queries) readOrgMember(ctx context.Context, held heldOrgMembers, userID string) (member orgMember, removedAt *time.Time, err error) {
	err = q.db.QueryRow(ctx, `
		SELECT m.user_id IS NOT NULL, m.read_at, f.read_at
		FROM (SELECT $1::uuid AS org_id, $2::text AS user_id) AS u
		LEFT JOIN org_members m USING (org_id, user_id)
		LEFT JOIN org_former_members f USING (org_id, user_id)`, held.orgID, userID,
	).Scan(&member.is, &member.readAt, &removedAt)
	if err != nil {
		return orgMember{}, nil, fmt.Errorf("read member: %w", err)
	}
	return member, removedAt, nil
}

// removeOrgMembers deletes users from one organization and everything they hold
// in its projects, and records that they were removed and when that was read. The
// caller runs it in changeOrgMembers.
func (q *Queries) removeOrgMembers(ctx context.Context, orgRef string, userIDs []string, readAt time.Time) error {
	if len(userIDs) == 0 {
		return nil
	}
	for _, statement := range []string{
		`DELETE FROM project_member_roles WHERE user_id = ANY($2::text[]) AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM resource_policies WHERE user_id = ANY($2::text[]) AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM tag_policies WHERE user_id = ANY($2::text[]) AND project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))`,
		`DELETE FROM org_members WHERE org_id = org_id_of($1) AND user_id = ANY($2::text[])`,
	} {
		if _, err := q.db.Exec(ctx, statement, orgRef, userIDs); err != nil {
			return err
		}
	}
	_, err := q.db.Exec(ctx, `
		INSERT INTO org_former_members AS f (org_id, user_id, read_at)
		SELECT org_id_of($1), u.user_id, $3 FROM unnest($2::text[]) AS u(user_id)
		ON CONFLICT (org_id, user_id) DO UPDATE SET removed_at = now(), read_at = EXCLUDED.read_at
		WHERE f.read_at IS NULL OR f.read_at < EXCLUDED.read_at`, orgRef, userIDs, readAt)
	return err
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

// requireOrgMember refuses a user outside the organization of a project. A project in no organization has no membership
// to check. Call it in the transaction of the change: the members of the organization do not change until it ends, so
// a removal either sees what the change wrote or is seen here. The lock comes after that of keepOneAdmin, which a
// change of the members never takes.
func (q *Queries) requireOrgMember(ctx context.Context, projectID, userID string) error {
	if _, err := q.db.Exec(ctx, `
		SELECT pg_advisory_xact_lock_shared(hashtext('org_members:' || org_ref_of(p.org_id)))
		FROM projects p WHERE p.id = $1 AND p.org_id IS NOT NULL`, projectID); err != nil {
		return fmt.Errorf("hold organization members: %w", err)
	}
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
