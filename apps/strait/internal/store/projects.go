package store

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
)

var ErrProjectNotFound = errors.New("project not found")

// ErrProjectContextMismatch is returned when a tenant-scoped write attempts to
// create or mutate data outside the database project context.
var ErrProjectContextMismatch = errors.New("project context mismatch")

// ErrProjectOrgMismatch is returned by CreateProject when a project with the
// requested ID already exists but belongs to a different org. This blocks the
// org-takeover attack where an upsert would silently move a project from one
// tenant to another by replaying its ID with an attacker-controlled org_id.
var ErrProjectOrgMismatch = errors.New("project already exists in a different organization")

// CreateProject upserts a project row. It makes a tenant rather than reading
// within one, so it takes no scope. On conflict (same ID), it refreshes
// name and updated_at and clears any prior tombstone, but only when the
// supplied org_id matches the existing row's org_id (or is empty, indicating
// the caller does not want to assert the org). It NEVER changes org_id on
// conflict — that would let any internal-secret caller seize another tenant's
// project by replaying its ID with a different org_id.
func (q *Queries) CreateProject(ctx context.Context, project *domain.Project) error {
	err := q.db.QueryRow(ctx, `
		INSERT INTO projects (id, org_id, name, created_at, updated_at, deleted_at)
		VALUES ($1, $2, $3, CURRENT_TIMESTAMP, NOW(), NULL)
		ON CONFLICT (id) DO UPDATE SET
			name       = EXCLUDED.name,
			updated_at = NOW(),
			deleted_at = NULL
		WHERE projects.org_id = EXCLUDED.org_id OR EXCLUDED.org_id = ''
		RETURNING created_at, updated_at`,
		project.ID, project.OrgID, project.Name,
	).Scan(&project.CreatedAt, &project.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// ON CONFLICT WHERE clause filtered out the update because the
			// existing project's org_id does not match the supplied org_id.
			return ErrProjectOrgMismatch
		}
		return fmt.Errorf("create project: %w", err)
	}
	return nil
}

// GetProject returns the live project the scope names, or ErrProjectNotFound.
func (q *Queries) GetProject(ctx context.Context, scope ProjectScope) (*domain.Project, error) {
	id, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get project: %w", err)
	}

	var p domain.Project
	err = q.db.QueryRow(ctx, `
		SELECT id, org_id, name, created_at, updated_at
		FROM projects
		WHERE id = $1
		  AND deleted_at IS NULL`, id,
	).Scan(&p.ID, &p.OrgID, &p.Name, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrProjectNotFound
		}
		return nil, fmt.Errorf("get project: %w", err)
	}
	return &p, nil
}

// ListProjectsByOrg returns the organization's live projects ordered by created_at.
func (q *Queries) ListProjectsByOrg(ctx context.Context, org OrgScope) ([]domain.Project, error) {
	projectIDs, err := bindOrgScope(org)
	if err != nil {
		return nil, fmt.Errorf("list projects by org: %w", err)
	}

	rows, err := q.db.Query(ctx, `
		SELECT id, org_id, name, created_at, updated_at
		FROM projects
		WHERE id = ANY($1::uuid[])
		  AND org_id = $2
		  AND deleted_at IS NULL
		ORDER BY created_at ASC`, projectIDs, org.OrgID())
	if err != nil {
		return nil, fmt.Errorf("list projects by org: %w", err)
	}
	defer rows.Close()

	var projects []domain.Project
	for rows.Next() {
		var p domain.Project
		if err := rows.Scan(&p.ID, &p.OrgID, &p.Name, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan project: %w", err)
		}
		projects = append(projects, p)
	}
	return projects, rows.Err()
}

// DeleteProject tombstones a project and cleans up active child records within
// a transaction. Jobs are soft-disabled (not deleted) to avoid FK violations
// from existing runs while preserving the historical org mapping used by cost records.
func (q *Queries) DeleteProject(ctx context.Context, scope ProjectScope) error {
	id, _, err := bindScope(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete project: %w", err)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		// Fallback for non-transactional callers (e.g. within an existing tx).
		return q.deleteProjectRows(ctx, id)
	}

	return q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		return tq.deleteProjectRows(ctx, id)
	})
}

func (q *Queries) deleteProjectRows(ctx context.Context, id string) error {
	// Verify the project is still active first.
	var exists bool
	err := q.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM projects
			WHERE id = $1
			  AND deleted_at IS NULL
		)
	`, id).Scan(&exists)
	if err != nil {
		return fmt.Errorf("check project exists: %w", err)
	}
	if !exists {
		return ErrProjectNotFound
	}

	// Clean up active child records before tombstoning the project row.
	cleanupQueries := []string{
		`DELETE FROM project_member_roles WHERE project_id = $1`,
		`DELETE FROM project_roles WHERE project_id = $1`,
		`DELETE FROM api_keys WHERE project_id = $1`,
		`DELETE FROM project_quotas WHERE project_id = $1`,
		`DELETE FROM usage_daily WHERE project_id = $1`,
		`UPDATE jobs SET enabled = false WHERE project_id = $1`,
		`UPDATE workflows SET enabled = false WHERE project_id = $1`,
		`UPDATE projects SET deleted_at = NOW(), updated_at = NOW() WHERE id = $1`,
	}

	for _, query := range cleanupQueries {
		if _, err := q.db.Exec(ctx, query, id); err != nil {
			return fmt.Errorf("delete project cleanup: %w", err)
		}
	}

	return nil
}

// CountProjectsByOrg returns the number of live projects in an organization.
func (q *Queries) CountProjectsByOrg(ctx context.Context, org OrgScope) (int, error) {
	projectIDs, err := bindOrgScope(org)
	if err != nil {
		return 0, fmt.Errorf("count projects by org: %w", err)
	}

	var count int
	err = q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM projects WHERE id = ANY($1::uuid[]) AND org_id = $2 AND deleted_at IS NULL`,
		projectIDs, org.OrgID(),
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count projects by org: %w", err)
	}
	return count, nil
}

// IsProjectRunnable reports whether a project is active and allowed to execute
// scheduled or workflow-triggered work.
func (q *Queries) IsProjectRunnable(ctx context.Context, scope ProjectScope) (bool, error) {
	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("check project runnable: %w", err)
	}

	var runnable bool
	err = q.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM projects
			WHERE id = $1
			  AND deleted_at IS NULL
			  AND COALESCE(suspended, false) = false
		)
	`, projectID).Scan(&runnable)
	if err != nil {
		return false, fmt.Errorf("check project runnable: %w", err)
	}
	return runnable, nil
}
