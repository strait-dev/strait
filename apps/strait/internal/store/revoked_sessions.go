package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// A session belongs to a person, not to a project, so these statements take no
// scope. Only the management secret writes them.

// RevokeSessions records sessions the sign-in service ended, until no token of
// theirs can still be valid. Rows past that time are dropped on the way.
func (q *Queries) RevokeSessions(ctx context.Context, sessionIDs []string, until time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RevokeSessions")
	defer span.End()

	if _, err := q.db.Exec(ctx, `
		INSERT INTO revoked_sessions (session_id, expires_at)
		SELECT DISTINCT session_id, $2::timestamptz FROM unnest($1::text[]) AS session_id
		ON CONFLICT (session_id) DO UPDATE
		SET expires_at = GREATEST(revoked_sessions.expires_at, EXCLUDED.expires_at)`,
		sessionIDs, until,
	); err != nil {
		return fmt.Errorf("revoke sessions: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM revoked_sessions WHERE expires_at < now()`); err != nil {
		return fmt.Errorf("prune revoked sessions: %w", err)
	}
	return nil
}

// IsSessionRevoked reports whether the sign-in service ended a session.
func (q *Queries) IsSessionRevoked(ctx context.Context, sessionID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.IsSessionRevoked")
	defer span.End()

	var revoked bool
	if err := q.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM revoked_sessions WHERE session_id = $1 AND expires_at > now())`,
		sessionID,
	).Scan(&revoked); err != nil {
		return false, fmt.Errorf("check revoked session: %w", err)
	}
	return revoked, nil
}
