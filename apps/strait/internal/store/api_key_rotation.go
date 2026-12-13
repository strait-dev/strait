package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// An automatic rotation delivers the new key to a webhook between two transactions: one that stores the
// replacement and one that puts it in the place of the old key. api_keys.pending_replacement_id names the
// replacement in between, so however a rotation ends early, the next one, a manual rotation or the revoke of
// the old key finds it and revokes it (specs/auditedchange).

// revokeUnfinishedReplacement is a WITH query that revokes the unfinished replacement of the key $1, which
// its own statement revokes or replaces. It locks the old key first, as a finish that is under way does. The
// statement has to read it (afterUnfinished), or PostgreSQL runs it last, when the old key is no longer valid.
func revokeUnfinishedReplacement(project string) string {
	return `unfinished AS (
			UPDATE api_keys SET revoked_at = now()
			WHERE project_id = ` + project + ` AND revoked_at IS NULL AND id = (
				SELECT pending_replacement_id FROM api_keys
				WHERE id = $1 AND project_id = ` + project + ` AND revoked_at IS NULL AND replaced_by_key_id IS NULL
				FOR UPDATE
			)
			RETURNING id
		)`
}

const afterUnfinished = ` AND (SELECT count(*) FROM unfinished) >= 0`

// StartAPIKeyRotation stores newKey as the unfinished replacement of the old key and revokes the one an
// earlier rotation left behind, so at most one works. It returns ErrAPIKeyNotRotatable when the old key
// was revoked or rotated.
func (q *Queries) StartAPIKeyRotation(ctx context.Context, scope ProjectScope, oldKeyID string, newKey *domain.APIKey) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StartAPIKeyRotation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("start api key rotation: %w", err)
	}
	if newKey.ProjectID != projectID {
		return fmt.Errorf("start api key rotation: project_id: %w", ErrScopeMismatch)
	}
	if newKey.ID == "" {
		newKey.ID = uuid.Must(uuid.NewV7()).String()
	}
	err = q.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		var left *string
		err := tx.db.QueryRow(ctx, `
			SELECT pending_replacement_id::text FROM api_keys
			WHERE id = $1 AND project_id = $2 AND revoked_at IS NULL AND replaced_by_key_id IS NULL
			FOR UPDATE`, oldKeyID, projectID).Scan(&left)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAPIKeyNotRotatable
		}
		if err != nil {
			return err
		}
		if left != nil {
			if _, err := tx.db.Exec(ctx, `
				UPDATE api_keys SET revoked_at = now()
				WHERE id = $1 AND project_id = $2 AND revoked_at IS NULL`, *left, projectID); err != nil {
				return fmt.Errorf("revoke the unfinished replacement: %w", err)
			}
		}
		if err := tx.CreateAPIKey(ctx, newKey); err != nil {
			return err
		}
		_, err = tx.db.Exec(ctx, `
			UPDATE api_keys SET pending_replacement_id = $3 WHERE id = $1 AND project_id = $2`,
			oldKeyID, projectID, newKey.ID)
		return err
	})
	if err != nil {
		return fmt.Errorf("start api key rotation: %w", err)
	}
	return nil
}

// FinishAPIKeyRotation puts the unfinished replacement in the place of the old key, which works until
// graceExpiresAt, and appends entry to the Record in the same transaction. It returns
// ErrAPIKeyNotRotatable, and writes neither, when the old key or its replacement was revoked since or
// another rotation started. A rotation that is finished already stays as it is, so a caller that lost the
// answer may call it again.
func (q *Queries) FinishAPIKeyRotation(
	ctx context.Context, scope ProjectScope, oldKeyID, newKeyID string, graceExpiresAt time.Time, entry domain.AuditEvent,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinishAPIKeyRotation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("finish api key rotation: %w", err)
	}
	if err := scope.Stamp(&entry.ProjectID); err != nil {
		return fmt.Errorf("finish api key rotation: %w", err)
	}
	err = q.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		tag, err := tx.db.Exec(ctx, `
			UPDATE api_keys AS old
			SET replaced_by_key_id = $3, grace_expires_at = $4, pending_replacement_id = NULL
			WHERE old.id = $1 AND old.project_id = $2 AND old.revoked_at IS NULL
			  AND old.replaced_by_key_id IS NULL AND old.pending_replacement_id = $3
			  AND EXISTS (SELECT 1 FROM api_keys AS new
			              WHERE new.id = $3 AND new.project_id = $2 AND new.revoked_at IS NULL)`,
			oldKeyID, projectID, newKeyID, graceExpiresAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var finished bool
			if err := tx.db.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM api_keys WHERE id = $1 AND project_id = $2 AND replaced_by_key_id = $3)`,
				oldKeyID, projectID, newKeyID).Scan(&finished); err != nil || finished {
				return err
			}
			return ErrAPIKeyNotRotatable
		}
		// A copy: the append fills what it is given, and a retry starts again.
		appended := entry
		return tx.AppendAuditEvents(ctx, &appended)
	})
	if err != nil {
		return fmt.Errorf("finish api key rotation: %w", err)
	}
	return nil
}

// AbandonAPIKeyRotation revokes the replacement of a rotation that was not finished. It leaves a
// finished one alone: a caller that lost the answer of FinishAPIKeyRotation may call it.
func (q *Queries) AbandonAPIKeyRotation(ctx context.Context, scope ProjectScope, oldKeyID, newKeyID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AbandonAPIKeyRotation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("abandon api key rotation: %w", err)
	}
	// The lock waits for a finish whose commit is still under way.
	if _, err := q.db.Exec(ctx, `
		WITH unfinished AS (
			SELECT pending_replacement_id FROM api_keys
			WHERE id = $1 AND project_id = $2 AND pending_replacement_id = $3
			FOR UPDATE
		)
		UPDATE api_keys SET revoked_at = now()
		WHERE id = (SELECT pending_replacement_id FROM unfinished) AND project_id = $2 AND revoked_at IS NULL`,
		oldKeyID, projectID, newKeyID); err != nil {
		return fmt.Errorf("abandon api key rotation: %w", err)
	}
	return nil
}
