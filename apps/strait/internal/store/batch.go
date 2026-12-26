package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// TopicTriggerBuffered is the event of a job trigger that somebody asked for and that waits for its run, in a debounce
// window or in a batch. The relay writes the trigger's entry in the Record from it, so a trigger takes no lock of the
// Record.
const TopicTriggerBuffered = "job.trigger_buffered"

// triggerBufferedEffect writes the TopicTriggerBuffered event of the row of stored, which the statement put in the buffer
// for the job $2 of the project $3. facts is the SQL of what the event says about stored as s, and traceparent and
// asked are the parameters of the trace and of who asked (events.Asked).
func triggerBufferedEffect(facts, traceparent, asked string) string {
	return `,
		event AS (
			INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
			SELECT $3::uuid, (SELECT j.environment_id FROM jobs j WHERE j.id = $2::uuid), '` + TopicTriggerBuffered + `',
			       'job_trigger', s.id::text, ` + traceparent + `,
			       jsonb_build_object('job_id', $2::uuid, 'project_id', $3::uuid, 'asked', ` + asked + `::jsonb) || ` + facts + `
			FROM stored s
		)`
}

// InsertBatchBufferItem buffers one trigger of a batch, with the trace of the span in ctx. One that somebody asked for
// leaves a TopicTriggerBuffered event.
func (q *Queries) InsertBatchBufferItem(ctx context.Context, item *domain.BatchBufferItem) error {
	q = q.forRecord(ctx, item.ProjectID)
	item.Traceparent = Traceparent(ctx)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertBatchBufferItem")
	defer span.End()

	if item.ID == "" {
		item.ID = domain.NewIDString()
	}

	query := `
		WITH stored AS (
			INSERT INTO batch_buffer (id, job_id, project_id, environment_id, batch_key, payload, tags, priority, triggered_by, created_by, traceparent)
			VALUES ($1, $2, $3, (SELECT j.environment_id FROM jobs j WHERE j.id = $2), $4, $5, $6, $7, $8, $9, $10)
			RETURNING id, created_at
		)`
	args := []any{
		item.ID, item.JobID, item.ProjectID, item.BatchKey, item.Payload, item.Tags,
		item.Priority, item.TriggeredBy, nilIfEmpty(item.CreatedBy), nilIfEmpty(item.Traceparent),
	}
	if len(item.Asked) > 0 {
		query += triggerBufferedEffect(`'{"buffered": true}'::jsonb`, "$10", "$11")
		args = append(args, []byte(item.Asked))
	}
	query += ` SELECT created_at FROM stored`

	err := q.db.QueryRow(ctx, query, args...).Scan(&item.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert batch buffer item: %w", err)
	}
	return nil
}

func (q *Queries) CountBatchBufferItems(ctx context.Context, jobID, batchKey string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountBatchBufferItems")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM batch_buffer WHERE job_id = $1 AND batch_key = $2`,
		jobID, batchKey,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count batch buffer items: %w", err)
	}
	return count, nil
}

// DrainBatchBuffer deletes and returns the oldest buffered items of one batch.
// Every drainer locks rows in the same order, so a second drainer waits for the
// first and each item is returned once.
func (q *Queries) DrainBatchBuffer(ctx context.Context, jobID, batchKey string, limit int) ([]domain.BatchBufferItem, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DrainBatchBuffer")
	defer span.End()

	query := `
		WITH drained AS (
			DELETE FROM batch_buffer
			WHERE id IN (
				SELECT id FROM batch_buffer
				WHERE job_id = $1 AND batch_key = $2
				ORDER BY created_at ASC, id ASC
				LIMIT $3
				FOR UPDATE
			)
			RETURNING id, job_id, project_id, batch_key, payload, tags, priority, triggered_by, created_by, created_at, COALESCE(traceparent, '')
		)
		SELECT * FROM drained ORDER BY created_at ASC`

	rows, err := q.db.Query(ctx, query, jobID, batchKey, limit)
	if err != nil {
		return nil, fmt.Errorf("drain batch buffer: %w", err)
	}
	defer rows.Close()

	items := make([]domain.BatchBufferItem, 0, limit)
	for rows.Next() {
		var item domain.BatchBufferItem
		var createdBy *string
		if err := rows.Scan(
			&item.ID, &item.JobID, &item.ProjectID, &item.BatchKey,
			&item.Payload, &item.Tags, &item.Priority, &item.TriggeredBy,
			&createdBy, &item.CreatedAt, &item.Traceparent,
		); err != nil {
			return nil, fmt.Errorf("drain batch buffer scan: %w", err)
		}
		if createdBy != nil {
			item.CreatedBy = *createdBy
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (q *Queries) DrainBatchBufferInTx(ctx context.Context, tx DBTX, jobID, batchKey string, limit int) ([]domain.BatchBufferItem, error) {
	return q.withDB(tx).DrainBatchBuffer(ctx, jobID, batchKey, limit)
}

func (q *Queries) ListBatchBufferItems(ctx context.Context, jobID, batchKey string, limit int) ([]domain.BatchBufferItem, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListBatchBufferItems")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		SELECT id, job_id, project_id, batch_key, payload, tags, priority, triggered_by, created_by, created_at, COALESCE(traceparent, '')
		FROM batch_buffer
		WHERE job_id = $1 AND batch_key = $2
		ORDER BY created_at ASC
		LIMIT $3`, jobID, batchKey, limit)
	if err != nil {
		return nil, fmt.Errorf("list batch buffer items: %w", err)
	}
	defer rows.Close()

	items := make([]domain.BatchBufferItem, 0, limit)
	for rows.Next() {
		var item domain.BatchBufferItem
		var createdBy *string
		if err := rows.Scan(
			&item.ID, &item.JobID, &item.ProjectID, &item.BatchKey,
			&item.Payload, &item.Tags, &item.Priority, &item.TriggeredBy,
			&createdBy, &item.CreatedAt, &item.Traceparent,
		); err != nil {
			return nil, fmt.Errorf("list batch buffer items scan: %w", err)
		}
		if createdBy != nil {
			item.CreatedBy = *createdBy
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (q *Queries) DeleteBatchBufferItems(ctx context.Context, ids []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteBatchBufferItems")
	defer span.End()

	if len(ids) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM batch_buffer WHERE id = ANY($1)`, ids); err != nil {
		return fmt.Errorf("delete batch buffer items: %w", err)
	}
	return nil
}

// FlushableBatchPage is the most batches ListFlushableBatches returns.
const FlushableBatchPage = 100

// ListFlushableBatches returns the due batches of jobs that take runs, except the
// held ones. Projects take turns, oldest batch first, so one project's backlog
// does not keep another's out of the page. The batches of a disabled or paused
// job stay buffered until it takes runs again or the sweep drops them.
func (q *Queries) ListFlushableBatches(ctx context.Context, held HeldBatches) ([]FlushableBatch, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListFlushableBatches")
	defer span.End()

	// A job with no batch window no longer collects triggers, so what it
	// collected before is due at once.
	query := `
		WITH due AS (
			SELECT bb.job_id, bb.project_id, bb.batch_key, COUNT(*) AS item_count, MIN(bb.created_at) AS oldest_at
			FROM batch_buffer bb
			JOIN jobs j ON j.id = bb.job_id
			WHERE j.enabled AND NOT j.paused
			  AND bb.project_id <> ALL(COALESCE($1::uuid[], '{}'))
			  AND bb.job_id <> ALL(COALESCE($5::uuid[], '{}'))
			  AND NOT EXISTS (
				SELECT 1 FROM unnest($2::uuid[], $3::text[]) AS held(job_id, batch_key)
				WHERE held.job_id = bb.job_id AND held.batch_key = bb.batch_key)
			GROUP BY bb.job_id, bb.project_id, bb.batch_key, j.batch_window_secs, j.batch_max_size
			HAVING j.batch_window_secs <= 0
			   OR (j.batch_max_size > 0 AND COUNT(*) >= j.batch_max_size)
			   OR (j.batch_window_secs > 0 AND MIN(bb.created_at) + (j.batch_window_secs || ' seconds')::interval <= NOW())
		), ranked AS (
			SELECT *, row_number() OVER (PARTITION BY project_id ORDER BY oldest_at, job_id, batch_key) AS project_rank
			FROM due
		)
		SELECT job_id, project_id, batch_key, item_count, oldest_at
		FROM ranked
		ORDER BY project_rank, oldest_at, job_id, batch_key
		LIMIT $4`

	rows, err := q.db.Query(ctx, query, held.ProjectIDs, held.JobIDs, held.BatchKeys, FlushableBatchPage, held.WholeJobIDs)
	if err != nil {
		return nil, fmt.Errorf("list flushable batches: %w", err)
	}
	defer rows.Close()

	batches := make([]FlushableBatch, 0, 16)
	for rows.Next() {
		var b FlushableBatch
		if err := rows.Scan(&b.JobID, &b.ProjectID, &b.BatchKey, &b.ItemCount, &b.OldestAt); err != nil {
			return nil, fmt.Errorf("list flushable batches scan: %w", err)
		}
		batches = append(batches, b)
	}
	return batches, rows.Err()
}
