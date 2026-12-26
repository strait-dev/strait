package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// ArchiveConsumedOutboxBatch moves up to batchSize consumed rows to the history
// table. One caller at a time archives; the others move nothing.
func (q *Queries) ArchiveConsumedOutboxBatch(ctx context.Context, olderThan time.Duration, batchSize int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ArchiveConsumedOutboxBatch")
	defer span.End()

	cutoff := time.Now().Add(-olderThan)

	query := `
		WITH archiver AS (
			SELECT pg_try_advisory_xact_lock(hashtextextended('strait:enqueue-outbox-archiver', 0)) AS leader
		),
		to_archive AS (
			SELECT eo.id,
			       COALESCE(eo.consumed_at, oc.updated_at, NOW()) AS archive_consumed_at
			FROM archiver
			CROSS JOIN enqueue_outbox eo
			LEFT JOIN outbox_claims oc ON oc.outbox_id = eo.id
			WHERE archiver.leader
			  AND (eo.error IS NULL OR eo.error = '')
			  AND (
			      (eo.consumed_at IS NOT NULL AND eo.consumed_at < $1)
			      OR (
			          eo.consumed_at IS NULL
			          AND oc.status = 'acked'
			          AND oc.updated_at <= $1
			      )
			  )
			ORDER BY COALESCE(eo.consumed_at, oc.updated_at, eo.created_at) ASC, eo.id ASC
			LIMIT $2
		),
		archived AS (
			INSERT INTO enqueue_outbox_history (
				id, project_id, job_id, payload, metadata, idempotency_key,
				scheduled_at, priority, created_at, consumed_at, error,
				retry_of_outbox_id, environment_id
			)
			SELECT
				eo.id, eo.project_id, eo.job_id, eo.payload, eo.metadata, eo.idempotency_key,
				eo.scheduled_at, eo.priority, eo.created_at, ta.archive_consumed_at, eo.error,
				eo.retry_of_outbox_id, eo.environment_id
			FROM enqueue_outbox eo
			JOIN to_archive ta ON ta.id = eo.id
			ON CONFLICT (id, consumed_at) DO NOTHING
			RETURNING id
		),
		deleted AS (
			DELETE FROM enqueue_outbox
			WHERE id IN (SELECT id FROM archived)
			RETURNING id
		),
		deleted_claims AS (
			DELETE FROM outbox_claims
			WHERE outbox_id IN (SELECT id FROM deleted)
			RETURNING outbox_id
		)
		SELECT COUNT(*), COALESCE((SELECT COUNT(*) FROM deleted_claims), 0) FROM deleted`

	var archived int64
	var deletedClaims int64
	if err := q.db.QueryRow(ctx, query, cutoff, batchSize).Scan(&archived, &deletedClaims); err != nil {
		return 0, fmt.Errorf("archive consumed outbox batch: %w", err)
	}
	return archived, nil
}

func (q *Queries) DeleteOutboxHistoryPastRetention(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteOutboxHistoryPastRetention")
	defer span.End()

	query := `
		DELETE FROM enqueue_outbox_history
		WHERE id IN (
			SELECT id FROM enqueue_outbox_history
			WHERE archived_at < $1
			LIMIT $2
		)`

	tag, err := q.db.Exec(ctx, query, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("delete outbox history past retention: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (q *Queries) EnsureOutboxHistoryPartitions(ctx context.Context, monthsAhead int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnsureOutboxHistoryPartitions")
	defer span.End()

	for i := 0; i <= monthsAhead; i++ {
		start := time.Now().AddDate(0, i, 0)
		month := time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)
		if _, err := q.db.Exec(ctx, `SELECT enqueue_outbox_history_add_partition($1::date)`,
			month.Format(time.DateOnly)); err != nil {
			return fmt.Errorf("ensure outbox history partition %s: %w", month.Format("2006-01"), err)
		}
	}
	return nil
}

// PurgeQuarantinedOutboxOlderThan drops the rows that were set aside with an error.
func (q *Queries) PurgeQuarantinedOutboxOlderThan(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeQuarantinedOutboxOlderThan")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		DELETE FROM enqueue_outbox
		WHERE id IN (
			SELECT id FROM enqueue_outbox
			WHERE consumed_at IS NOT NULL
			  AND error IS NOT NULL AND error <> ''
			  AND consumed_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("purge stale quarantined outbox: %w", err)
	}
	return tag.RowsAffected(), nil
}
