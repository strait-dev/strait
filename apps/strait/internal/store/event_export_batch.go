package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
)

// ExportBatchKind says what an export batch carries.
type ExportBatchKind string

const (
	// ExportBatchEvents carries the analytics rows of its events.
	ExportBatchEvents ExportBatchKind = "events"
	// ExportBatchTimeline carries a page of the timelines of its events' runs.
	ExportBatchTimeline ExportBatchKind = "timeline"
)

// ExportBatch is the analytics export's place: the batch that is written down and not yet marked, or, when ID is empty,
// where the next one starts.
type ExportBatch struct {
	// ID is the token the batch is sent under.
	ID   string
	Kind ExportBatchKind
	// OpenedAt is when the batch was written down. Every send of it goes to that day.
	OpenedAt time.Time
	// EventIDs are the events of the batch, or those whose timelines are still to be copied.
	EventIDs []string
	// RowIDs are the timeline rows of the batch.
	RowIDs []string
	// SplitTables are the analytics tables that refused the batch whole and get its rows event by event.
	SplitTables []string
	// Last reports that no timeline row follows the batch.
	Last bool
	// Cursor is the last timeline row of the batch. Only its run, time and id are kept.
	Cursor OutboxRunEvent
}

// ReadExportBatch returns the export's place, and the zero one when nothing is under way. The caller holds the relay
// fence.
func (q *Queries) ReadExportBatch(ctx context.Context, system SystemScope) (ExportBatch, error) {
	if err := bindSystemScope(system); err != nil {
		return ExportBatch{}, fmt.Errorf("read export batch: %w", err)
	}
	const query = `
		SELECT COALESCE(batch_id::text, ''), kind, opened_at, event_ids::text[], row_ids::text[], split_tables, last_page,
		       COALESCE(cursor_run_id::text, ''), cursor_created_at, COALESCE(cursor_row_id::text, '')
		FROM event_export_batch`
	var (
		b  ExportBatch
		at pgtype.Timestamptz
	)
	err := q.db.QueryRow(ctx, query).Scan(&b.ID, &b.Kind, &b.OpenedAt, &b.EventIDs, &b.RowIDs, &b.SplitTables, &b.Last,
		&b.Cursor.RunID, &at, &b.Cursor.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ExportBatch{}, nil
	}
	if err != nil {
		return ExportBatch{}, fmt.Errorf("read export batch: %w", err)
	}
	b.Cursor.CreatedAt = at.Time
	return b, nil
}

// OpenExportBatch writes the batch down and returns it with the id and the time it got. The caller holds the relay fence
// and has seen that no batch is open.
func (q *Queries) OpenExportBatch(ctx context.Context, system SystemScope, b ExportBatch) (ExportBatch, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenExportBatch")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return ExportBatch{}, fmt.Errorf("open export batch: %w", err)
	}
	// The condition keeps an open batch: replacing one would send its rows again under another token.
	const query = `
		INSERT INTO event_export_batch AS b
		       (batch_id, kind, event_ids, row_ids, last_page, cursor_run_id, cursor_created_at, cursor_row_id)
		VALUES (uuidv7(), $1, $2::uuid[], COALESCE($3::uuid[], '{}'), $4, $5::uuid, $6, $7::uuid)
		ON CONFLICT (id) DO UPDATE
		SET batch_id = EXCLUDED.batch_id, kind = EXCLUDED.kind, opened_at = EXCLUDED.opened_at,
		    event_ids = EXCLUDED.event_ids, row_ids = EXCLUDED.row_ids, split_tables = '{}', last_page = EXCLUDED.last_page,
		    cursor_run_id = EXCLUDED.cursor_run_id, cursor_created_at = EXCLUDED.cursor_created_at,
		    cursor_row_id = EXCLUDED.cursor_row_id
		WHERE b.batch_id IS NULL
		RETURNING batch_id::text, opened_at`
	runID, at, rowID := exportCursor(b.Cursor)
	if err := q.db.QueryRow(ctx, query, b.Kind, b.EventIDs, b.RowIDs, b.Last, runID, at, rowID).
		Scan(&b.ID, &b.OpenedAt); err != nil {
		return ExportBatch{}, fmt.Errorf("open export batch: %w", err)
	}
	return b, nil
}

// SplitExportBatch notes that a table refused the open batch and gets its rows event by event from here on. It commits
// before the first of them is sent: they carry tokens of their own, so the batch must never go to that table whole
// again. The caller holds the relay fence.
func (q *Queries) SplitExportBatch(ctx context.Context, system SystemScope, batchID, table string) error {
	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("split export batch: %w", err)
	}
	const query = `UPDATE event_export_batch SET split_tables = array_append(split_tables, $2) WHERE batch_id = $1::uuid`
	tag, err := q.db.Exec(ctx, query, batchID, table)
	if err != nil {
		return fmt.Errorf("split export batch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("split export batch: batch %s is not open", batchID)
	}
	return nil
}

// CloseExportBatch ends the open batch. The timelines of the events in left are still to be copied, from after the
// batch's last row on; with none left nothing is under way any more. The caller holds the relay fence and marks the
// batch's events in the same transaction.
func (q *Queries) CloseExportBatch(ctx context.Context, system SystemScope, batchID string, left []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CloseExportBatch")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("close export batch: %w", err)
	}
	query, args := `DELETE FROM event_export_batch WHERE batch_id = $1::uuid`, []any{batchID}
	if len(left) > 0 {
		query = `
			UPDATE event_export_batch SET batch_id = NULL, kind = 'timeline', event_ids = $2::uuid[], row_ids = '{}',
			       split_tables = '{}'
			WHERE batch_id = $1::uuid`
		args = append(args, left)
	}
	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("close export batch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("close export batch: batch %s is not open", batchID)
	}
	return nil
}

// exportCursor is the cursor as column values, all NULL for the zero one.
func exportCursor(cursor OutboxRunEvent) (runID *string, at *time.Time, rowID *string) {
	if cursor.RunID == "" {
		return nil, nil, nil
	}
	return &cursor.RunID, &cursor.CreatedAt, &cursor.ID
}

// ListUnexportedOutboxEvents returns published events that the analytics export
// has not taken, oldest first. An event of a shape above maxVersion is left for a
// relay that can read it.
func (q *Queries) ListUnexportedOutboxEvents(ctx context.Context, system SystemScope, maxVersion, limit int) ([]OutboxEvent, error) {
	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	query := `
		SELECT ` + outboxColumns + `
		FROM event_outbox
		WHERE ` + outboxAwaitsExport + ` AND version <= $1
		ORDER BY seq
		LIMIT $2`
	return q.queryOutbox(ctx, query, maxVersion, limit)
}

// ListExportBatchEvents returns the named events that are still to be exported, oldest first.
func (q *Queries) ListExportBatchEvents(ctx context.Context, system SystemScope, ids []string) ([]OutboxEvent, error) {
	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	query := `
		SELECT ` + outboxColumns + `
		FROM event_outbox
		WHERE id = ANY($1::uuid[]) AND exported_at IS NULL
		ORDER BY seq`
	return q.queryOutbox(ctx, query, ids)
}

const outboxRunEventColumns = `id::text, run_id::text, type, COALESCE(level, ''),
		       CASE WHEN lower(btrim(level)) = 'error' THEN COALESCE(message, '') ELSE '' END, created_at`

// ListExportBatchRunEvents returns the named timeline rows in the order of ListOutboxRunEvents. A row that is gone is
// left out.
func (q *Queries) ListExportBatchRunEvents(ctx context.Context, system SystemScope, ids []string) ([]OutboxRunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListExportBatchRunEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox run events: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT `+outboxRunEventColumns+`
		FROM run_events
		WHERE id = ANY($1::uuid[])
		ORDER BY run_id, created_at, id`, ids)
	if err != nil {
		return nil, fmt.Errorf("list outbox run events: %w", err)
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[OutboxRunEvent])
	if err != nil {
		return nil, fmt.Errorf("list outbox run events: %w", err)
	}
	return events, nil
}
