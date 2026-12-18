package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

var (
	// ErrSupportGrantNotFound is a support grant that does not exist, or that opens nothing: it expired, was
	// revoked, or its project is deleted. A caller cannot tell these apart.
	ErrSupportGrantNotFound = errors.New("support grant not found")
	// ErrSupportGrantLimit is a project that has domain.MaxOpenSupportGrants open grants.
	ErrSupportGrantLimit = errors.New("too many open support grants")
)

// openSupportGrant selects the grants that open something now. The clock is the one of the database and not of
// the transaction, so a grant that ends while a statement waits for its row is over.
const openSupportGrant = `revoked_at IS NULL AND expires_at > clock_timestamp()`

const selectSupportGrants = `SELECT id, project_id, environment_id, name, key_hash, key_prefix, values_allowed,
	       created_by, created_at, expires_at, revoked_at
	FROM support_grants`

func scanSupportGrant(row scanTarget) (*domain.SupportGrant, error) {
	var (
		grant         domain.SupportGrant
		environmentID *string
	)
	if err := row.Scan(&grant.ID, &grant.ProjectID, &environmentID, &grant.Name, &grant.KeyHash, &grant.KeyPrefix,
		&grant.ValuesAllowed, &grant.CreatedBy, &grant.CreatedAt, &grant.ExpiresAt, &grant.RevokedAt); err != nil {
		return nil, err
	}
	if environmentID != nil {
		grant.EnvironmentID = *environmentID
	}
	return &grant, nil
}

// CreateSupportGrant stores a grant that is good for lifetime from now, on the clock of the database, and fills in
// its id and times. It returns ErrSupportGrantLimit for a project with domain.MaxOpenSupportGrants open ones.
// It also deletes the grants of the project that ended domain.SupportGrantRetention ago.
func (q *Queries) CreateSupportGrant(ctx context.Context, scope ProjectScope, grant *domain.SupportGrant, lifetime time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateSupportGrant")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create support grant: %w", err)
	}
	if err := scope.Stamp(&grant.ProjectID); err != nil {
		return fmt.Errorf("create support grant: %w", err)
	}
	created := *grant
	err = q.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		// Two creates must not both see the last free place. The count is a statement of its own, so that it
		// sees what the holder of the lock committed.
		if _, err := tx.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('support_grants:' || $1::text, 0))`, projectID); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, `
			DELETE FROM support_grants
			WHERE project_id = $1 AND LEAST(revoked_at, expires_at) < now() - make_interval(secs => $2)`,
			projectID, domain.SupportGrantRetention.Seconds()); err != nil {
			return err
		}
		var open int
		if err := tx.db.QueryRow(ctx, `SELECT count(*) FROM support_grants WHERE project_id = $1 AND `+openSupportGrant, projectID).Scan(&open); err != nil {
			return err
		}
		if open >= domain.MaxOpenSupportGrants {
			return ErrSupportGrantLimit
		}
		return tx.db.QueryRow(ctx, `
			INSERT INTO support_grants (project_id, environment_id, name, key_hash, key_prefix, values_allowed, created_by, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, now() + make_interval(secs => $8))
			RETURNING id, created_at, expires_at`,
			projectID, dbscan.NilIfEmptyString(grant.EnvironmentID), grant.Name, grant.KeyHash, grant.KeyPrefix,
			grant.ValuesAllowed, grant.CreatedBy, lifetime.Seconds()).Scan(&created.ID, &created.CreatedAt, &created.ExpiresAt)
	})
	if err != nil {
		return fmt.Errorf("create support grant: %w", err)
	}
	*grant = created
	return nil
}

// ListSupportGrants lists the grants of a project, also those that ended, newest first.
func (q *Queries) ListSupportGrants(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.SupportGrant, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListSupportGrants")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list support grants: %w", err)
	}
	args := sqlArgs{projectID}
	query := selectSupportGrants + ` WHERE project_id = $1 AND ` + liveProject("$1") +
		keysetAfter(&args, cursor, "created_at", "id", newestFirst) +
		keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list support grants: %w", err)
	}
	defer rows.Close()
	grants := make([]domain.SupportGrant, 0, 8)
	for rows.Next() {
		grant, err := scanSupportGrant(rows)
		if err != nil {
			return nil, fmt.Errorf("list support grants: %w", err)
		}
		grants = append(grants, *grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list support grants: %w", err)
	}
	return grants, nil
}

// RevokeSupportGrant ends a grant of the project. It waits for a read of the grant that is being recorded, and no
// read is recorded after it.
func (q *Queries) RevokeSupportGrant(ctx context.Context, scope ProjectScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RevokeSupportGrant")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("revoke support grant: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE support_grants SET revoked_at = clock_timestamp()
		WHERE id = $1 AND project_id = $2 AND revoked_at IS NULL`, id, projectID)
	if err != nil {
		return fmt.Errorf("revoke support grant: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("revoke support grant: %w", ErrSupportGrantNotFound)
	}
	return nil
}

// GetOpenSupportGrantByHash finds the grant of a support key. Only a grant that is open on the clock of the
// database is found. The project is what the lookup finds, so the caller has none yet. Its answer is never
// cached: a revoke counts from the next read on.
func (q *Queries) GetOpenSupportGrantByHash(ctx context.Context, keyHash string) (*domain.SupportGrant, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOpenSupportGrantByHash")
	defer span.End()

	grant, err := scanSupportGrant(q.db.QueryRow(ctx, selectSupportGrants+`
		WHERE key_hash = $1 AND `+openSupportGrant+` AND `+liveProject("support_grants.project_id"), keyHash))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrSupportGrantNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get support grant by hash: %w", err)
	}
	return grant, nil
}

// RecordSupportRead writes entry to the Record of the project when the grant is still open, and returns
// ErrSupportGrantNotFound when it is not. Call it after the bundle was read and before any of it is sent. The
// grant is checked and the entry written in one transaction that holds the grant, so no read follows a revoke,
// and a read that cannot be recorded does not happen.
func (q *Queries) RecordSupportRead(ctx context.Context, scope ProjectScope, grantID string, entry domain.AuditEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordSupportRead")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("record support read: %w", err)
	}
	if err := scope.Stamp(&entry.ProjectID); err != nil {
		return fmt.Errorf("record support read: %w", err)
	}
	err = q.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		var id string
		err := tx.db.QueryRow(ctx, `
			SELECT id FROM support_grants
			WHERE id = $1 AND project_id = $2 AND `+openSupportGrant+` AND `+liveProject("$2")+`
			FOR SHARE`, grantID, projectID).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrSupportGrantNotFound
		}
		if err != nil {
			return err
		}
		// A copy: the append fills what it is given, and a retry starts again.
		appended := entry
		return tx.AppendAuditEvents(ctx, &appended)
	})
	if err != nil {
		return fmt.Errorf("record support read: %w", err)
	}
	return nil
}
