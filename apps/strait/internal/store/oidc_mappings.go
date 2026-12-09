package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

var (
	ErrOIDCMappingNotFound = errors.New("oidc claim mapping not found")
	ErrOIDCMappingExists   = errors.New("a mapping for this claim value already exists")
)

// CreateOIDCClaimMapping stores a mapping to a role of the scope's project.
func (q *Queries) CreateOIDCClaimMapping(ctx context.Context, scope ProjectScope, mapping *domain.OIDCClaimMapping) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateOIDCClaimMapping")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create oidc claim mapping: %w", err)
	}

	if err := scope.Stamp(&mapping.ProjectID); err != nil {
		return fmt.Errorf("create oidc claim mapping: %w", err)
	}
	if mapping.Scopes == nil {
		mapping.Scopes = []string{}
	}
	err = q.db.QueryRow(ctx, `
		INSERT INTO oidc_claim_mappings (project_id, claim_name, claim_value, role_id, scopes, created_by)
		SELECT $1, $2, $3, r.id, $5, NULLIF($6, '')
		FROM project_roles r
		WHERE r.id = $4 AND r.project_id = $1
		ON CONFLICT DO NOTHING
		RETURNING id::text, created_at`,
		mapping.ProjectID, mapping.ClaimName, mapping.ClaimValue, mapping.RoleID, mapping.Scopes, mapping.CreatedBy,
	).Scan(&mapping.ID, &mapping.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		// No row is either a role the project lacks or a claim value already
		// mapped, which is skipped instead of raising a unique violation that
		// would abort the request transaction.
		var roleExists bool
		if err := q.db.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM project_roles WHERE id = $2 AND project_id = $1)`,
			mapping.ProjectID, mapping.RoleID).Scan(&roleExists); err != nil {
			return fmt.Errorf("create oidc claim mapping: %w", err)
		}
		if roleExists {
			return fmt.Errorf("create oidc claim mapping: %w", ErrOIDCMappingExists)
		}
		return fmt.Errorf("create oidc claim mapping: %w", ErrRoleNotFound)
	}
	if err != nil {
		return fmt.Errorf("create oidc claim mapping: %w", err)
	}
	return nil
}

// ListOIDCClaimMappings returns the project's mappings, each with the
// permissions its role gives, including inherited ones.
func (q *Queries) ListOIDCClaimMappings(ctx context.Context, scope ProjectScope) ([]domain.OIDCClaimMapping, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOIDCClaimMappings")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list oidc claim mappings: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		WITH RECURSIVE role_tree AS (
			SELECT r.id AS root, r.parent_role_id, r.permissions, 1 AS depth
			FROM project_roles r
			WHERE r.project_id = $1
			  AND r.id IN (SELECT role_id FROM oidc_claim_mappings WHERE project_id = $1)
			UNION ALL
			SELECT t.root, p.parent_role_id, p.permissions, t.depth + 1
			FROM role_tree t
			JOIN project_roles p ON p.id = t.parent_role_id AND p.project_id = $1
			WHERE t.depth < `+strconv.Itoa(maxRoleInheritanceDepth)+`
		)
		SELECT m.id::text, m.project_id::text, m.claim_name, m.claim_value, m.role_id::text, m.scopes,
		       COALESCE(m.created_by, ''), m.created_at,
		       ARRAY(SELECT DISTINCT permission FROM role_tree t, unnest(t.permissions) AS permission
		             WHERE t.root = m.role_id ORDER BY permission)
		FROM oidc_claim_mappings m
		WHERE m.project_id = $1
		ORDER BY m.claim_name, m.claim_value`, projectID)
	if err != nil {
		return nil, fmt.Errorf("list oidc claim mappings: %w", err)
	}
	defer rows.Close()

	mappings := []domain.OIDCClaimMapping{}
	for rows.Next() {
		var m domain.OIDCClaimMapping
		if err := rows.Scan(&m.ID, &m.ProjectID, &m.ClaimName, &m.ClaimValue, &m.RoleID, &m.Scopes,
			&m.CreatedBy, &m.CreatedAt, &m.RolePermissions); err != nil {
			return nil, fmt.Errorf("list oidc claim mappings scan: %w", err)
		}
		mappings = append(mappings, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list oidc claim mappings rows: %w", err)
	}
	return mappings, nil
}

// DeleteOIDCClaimMapping removes one mapping of the scope's project.
func (q *Queries) DeleteOIDCClaimMapping(ctx context.Context, scope ProjectScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteOIDCClaimMapping")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete oidc claim mapping: %w", err)
	}
	tag, err := q.db.Exec(ctx,
		`DELETE FROM oidc_claim_mappings WHERE project_id = $1 AND id::text = $2`, projectID, id)
	if err != nil {
		return fmt.Errorf("delete oidc claim mapping: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("delete oidc claim mapping: %w", ErrOIDCMappingNotFound)
	}
	return nil
}
