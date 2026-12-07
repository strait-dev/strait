package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// A dead_letter run is visible while visible_until is NULL; masking sets it. The depth caps count
// visible runs, which idx_runs_dead_letter covers.

// DLQDepth returns the count of visible dead_letter runs for (projectID, jobID).
func (q *Queries) DLQDepth(ctx context.Context, projectID, jobID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DLQDepth")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs r
		WHERE r.project_id = $1 AND r.definition_id = $2 AND r.state = 'dead_letter' AND r.visible_until IS NULL
		  AND `+dlqNotReplayed,
		projectID, jobID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("dlq depth: %w", err)
	}
	return count, nil
}

// DLQDepthByProject aggregates all jobs in a project.
func (q *Queries) DLQDepthByProject(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DLQDepthByProject")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs r
		WHERE r.project_id = $1 AND r.state = 'dead_letter' AND r.visible_until IS NULL
		  AND `+dlqNotReplayed,
		projectID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("dlq depth by project: %w", err)
	}
	return count, nil
}

// MaskOldDLQRows soft-deletes up to `limit` dead_letter runs whose finished_at is older than
// `retention`. Used by the DLQ age-out archiver. A project that keeps dead letters for a number of
// days of its own sees them for at least that long.
func (q *Queries) MaskOldDLQRows(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MaskOldDLQRows")
	defer span.End()

	if limit <= 0 {
		limit = 1000
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE runs SET visible_until = now()
		WHERE id IN (
			SELECT r.id FROM runs r
			LEFT JOIN project_settings s ON s.project_id = r.project_id
			WHERE r.state = 'dead_letter' AND r.visible_until IS NULL AND r.finished_at < $1
			  AND (s.retention_dead_letter_days IS NULL
			       OR r.finished_at < now() - make_interval(days => s.retention_dead_letter_days))
			ORDER BY r.finished_at
			LIMIT $2
		) AND state = 'dead_letter' AND visible_until IS NULL`,
		time.Now().UTC().Add(-retention), limit)
	if err != nil {
		return 0, fmt.Errorf("mask old dlq rows: %w", err)
	}
	return tag.RowsAffected(), nil
}

// OldestUnmaskedDLQAge returns the age in seconds of the oldest visible
// dead_letter row (finished_at). Returns 0 if no visible DLQ rows exist.
// The DLQ age gauge feeds this into Grafana so alerts fire when age-out
// falls behind.
func (q *Queries) OldestUnmaskedDLQAge(ctx context.Context) (float64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OldestUnmaskedDLQAge")
	defer span.End()
	var age float64
	err := q.db.QueryRow(ctx, `
		SELECT COALESCE(extract(epoch FROM now() - min(finished_at)), 0)
		FROM runs r
		WHERE r.state = 'dead_letter' AND r.visible_until IS NULL AND `+dlqNotReplayed).Scan(&age)
	if err != nil {
		return 0, fmt.Errorf("oldest unmasked dlq age: %w", err)
	}
	return age, nil
}

// MaskOldestDLQRow soft-deletes the single oldest dead_letter run for
// (projectID, jobID) and returns its id, or "" when there is none. Used by the
// drop_oldest overflow policy to make room for a new failure without letting
// the DLQ grow unbounded.
func (q *Queries) MaskOldestDLQRow(ctx context.Context, projectID, jobID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MaskOldestDLQRow")
	defer span.End()

	var id string
	err := q.db.QueryRow(ctx, `
		UPDATE runs SET visible_until = now()
		WHERE id = (
			SELECT r.id FROM runs r
			WHERE r.project_id = $1 AND r.definition_id = $2 AND r.state = 'dead_letter' AND r.visible_until IS NULL
			  AND `+dlqNotReplayed+`
			ORDER BY r.finished_at
			LIMIT 1
			FOR UPDATE
		)
		RETURNING id`, projectID, jobID).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("mask oldest dlq row: %w", err)
	}
	return id, nil
}
