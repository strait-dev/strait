package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
	"strait/internal/domain"
)

var (
	// ErrConnectionNotFound means the scope has no such connection.
	ErrConnectionNotFound = errors.New("connection not found")
	// ErrConnectionExists means the environment already has a connection to
	// the same outside account.
	ErrConnectionExists = errors.New("connection already exists")
	// ErrConnectionRevoked means the connection has no tokens left.
	ErrConnectionRevoked = errors.New("connection is revoked")
)

// connectionColumns never include tokens_sealed.
const connectionColumns = `id::text, project_id::text, environment_id::text, provider, label, external_account_id,
	scopes, state, COALESCE(key_version, ''), expires_at, revoked_at, COALESCE(created_by, ''), created_at, updated_at`

// connectionInScope filters on the scope's project ($1) and, for an
// environment-bound scope, its environment ($2).
func connectionInScope() string {
	return `project_id = $1
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND ` + liveProject("$1")
}

func scanConnection(scanner scanTarget) (*domain.Connection, error) {
	var c domain.Connection
	err := scanner.Scan(
		&c.ID, &c.ProjectID, &c.EnvironmentID, &c.Provider, &c.Label, &c.ExternalAccountID,
		&c.Scopes, &c.State, &c.KeyVersion, &c.ExpiresAt, &c.RevokedAt, &c.CreatedBy, &c.CreatedAt, &c.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// CreateConnection seals tokens and stores an active connection. A revoked
// connection to the same account is made active again.
func (q *Queries) CreateConnection(ctx context.Context, scope Scope, c *domain.Connection, tokens crypto.Secret) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateConnection")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create connection: %w", err)
	}
	if err := scope.Stamp(&c.ProjectID, &c.EnvironmentID); err != nil {
		return fmt.Errorf("create connection: %w", err)
	}
	if err := q.requireWritableProject(ctx, projectID); err != nil {
		return fmt.Errorf("create connection: %w", err)
	}
	envelope, keyVersion, err := q.sealValue(ctx, projectID, environmentID, tokens)
	if err != nil {
		return fmt.Errorf("create connection: %w", err)
	}
	if c.ID == "" {
		c.ID = uuid.Must(uuid.NewV7()).String()
	}
	scopes := c.Scopes
	if scopes == nil {
		scopes = []string{}
	}

	stored, err := scanConnection(q.db.QueryRow(ctx, `
		INSERT INTO connections AS c (id, project_id, environment_id, provider, label, external_account_id,
			scopes, tokens_sealed, key_version, state, expires_at, created_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'active', $10, NULLIF($11, ''))
		ON CONFLICT (project_id, environment_id, provider, external_account_id) DO UPDATE SET
			label = EXCLUDED.label,
			scopes = EXCLUDED.scopes,
			tokens_sealed = EXCLUDED.tokens_sealed,
			key_version = EXCLUDED.key_version,
			state = 'active',
			expires_at = EXCLUDED.expires_at,
			revoked_at = NULL,
			updated_at = NOW()
		WHERE c.state = 'revoked'
		RETURNING `+connectionColumns,
		c.ID, projectID, environmentID, c.Provider, c.Label, c.ExternalAccountID,
		scopes, envelope, keyVersion, c.ExpiresAt, c.CreatedBy,
	))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConnectionExists
		}
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			return refusedAs(ErrEnvironmentNotFound, err)
		}
		return fmt.Errorf("create connection: %w", err)
	}
	*c = *stored
	return nil
}

// GetConnection returns a connection without its tokens.
func (q *Queries) GetConnection(ctx context.Context, scope TenantScope, id string) (*domain.Connection, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetConnection")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get connection: %w", err)
	}
	c, err := scanConnection(q.db.QueryRow(ctx,
		`SELECT `+connectionColumns+` FROM connections WHERE id = $3 AND `+connectionInScope(),
		projectID, environmentID, id,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrConnectionNotFound
		}
		return nil, fmt.Errorf("get connection: %w", err)
	}
	return c, nil
}

// ListConnections lists connections, newest first, without their tokens.
func (q *Queries) ListConnections(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Connection, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListConnections")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list connections: %w", err)
	}
	args := sqlArgs{projectID, environmentID}
	query := `SELECT ` + connectionColumns + ` FROM connections WHERE ` + connectionInScope() +
		keysetAfter(&args, cursor, "created_at", "id", newestFirst) +
		keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list connections: %w", err)
	}
	defer rows.Close()

	var connections []domain.Connection
	for rows.Next() {
		c, err := scanConnection(rows)
		if err != nil {
			return nil, fmt.Errorf("list connections scan: %w", err)
		}
		connections = append(connections, *c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list connections rows: %w", err)
	}
	return connections, nil
}

// OpenConnectionTokens returns the plain tokens of a connection that is not
// revoked.
func (q *Queries) OpenConnectionTokens(ctx context.Context, scope TenantScope, id string) (crypto.Secret, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenConnectionTokens")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return crypto.Secret{}, fmt.Errorf("open connection tokens: %w", err)
	}
	var owner string
	var envelope []byte
	err = q.db.QueryRow(ctx,
		`SELECT environment_id::text, tokens_sealed FROM connections WHERE id = $3 AND `+connectionInScope(),
		projectID, environmentID, id,
	).Scan(&owner, &envelope)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return crypto.Secret{}, ErrConnectionNotFound
		}
		return crypto.Secret{}, fmt.Errorf("open connection tokens: %w", err)
	}
	if envelope == nil {
		return crypto.Secret{}, ErrConnectionRevoked
	}
	tokens, err := q.openValue(ctx, projectID, owner, domain.NewSealedValue(envelope))
	if err != nil {
		return crypto.Secret{}, fmt.Errorf("open connection tokens: %w", err)
	}
	return tokens, nil
}

// UpdateConnectionTokens replaces the tokens of a connection that is not
// revoked and marks it active.
func (q *Queries) UpdateConnectionTokens(ctx context.Context, scope TenantScope, id string, tokens crypto.Secret, expiresAt *time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateConnectionTokens")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update connection tokens: %w", err)
	}

	current, err := q.GetConnection(ctx, scope, id)
	if err != nil {
		return err
	}
	if current.State == domain.ConnectionRevoked {
		return ErrConnectionRevoked
	}
	envelope, keyVersion, err := q.sealValue(ctx, current.ProjectID, current.EnvironmentID, tokens)
	if err != nil {
		return fmt.Errorf("update connection tokens: %w", err)
	}
	return q.changeConnection(ctx, scope, id,
		`state = 'active', tokens_sealed = $4, key_version = $5, expires_at = $6`,
		envelope, keyVersion, expiresAt)
}

// ExpireConnection marks an active connection's tokens as no longer usable.
func (q *Queries) ExpireConnection(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ExpireConnection")
	defer span.End()

	return q.changeConnection(ctx, scope, id, `state = 'expired'`)
}

// RevokeConnection drops a connection's tokens. The row stays until the purge.
func (q *Queries) RevokeConnection(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RevokeConnection")
	defer span.End()

	return q.changeConnection(ctx, scope, id,
		`state = 'revoked', tokens_sealed = NULL, key_version = NULL, revoked_at = NOW()`)
}

// changeConnection updates a connection that is not revoked. set is a fixed
// list of assignments whose parameters start at $4.
func (q *Queries) changeConnection(ctx context.Context, scope TenantScope, id, set string, args ...any) error {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("change connection: %w", err)
	}
	tag, err := q.db.Exec(ctx,
		`UPDATE connections SET `+set+`, updated_at = NOW()
		 WHERE id = $3 AND state <> 'revoked' AND `+connectionInScope(),
		append([]any{projectID, environmentID, id}, args...)...,
	)
	if err != nil {
		return fmt.Errorf("change connection: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	if _, err := q.GetConnection(ctx, scope, id); err != nil {
		return err
	}
	return ErrConnectionRevoked
}

// PurgeRevokedConnections deletes connections revoked before the given time.
func (q *Queries) PurgeRevokedConnections(ctx context.Context, scope SystemScope, before time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeRevokedConnections")
	defer span.End()

	if err := bindSystemScope(scope); err != nil {
		return 0, fmt.Errorf("purge revoked connections: %w", err)
	}
	var purged int64
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		tag, err := tq.db.Exec(ctx, `DELETE FROM connections WHERE state = 'revoked' AND revoked_at < $1`, before)
		purged = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("purge revoked connections: %w", err)
	}
	return purged, nil
}
