package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// PurgeDeadAPIKeys deletes up to limit keys, of any project, that stopped
// working before cutoff: revoked, expired, or past their rotation grace. A key
// that still authenticates never matches.
func (q *Queries) PurgeDeadAPIKeys(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeDeadAPIKeys")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		DELETE FROM api_keys
		WHERE id IN (
			SELECT id FROM api_keys
			WHERE revoked_at < $1 OR expires_at < $1 OR grace_expires_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("purge dead api keys: %w", err)
	}
	return tag.RowsAffected(), nil
}
