package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// UpsertDebouncePending stores the newest trigger of its debounce key, with the trace of the span in ctx. A
// trigger with a Window fires that long after now on the database clock, and gets the time as its FireAt. One that
// somebody asked for leaves a TopicTriggerBuffered event, also when it changes nothing about the pending row.
func (q *Queries) UpsertDebouncePending(ctx context.Context, d *domain.DebouncePending) error {
	q = q.forRecord(ctx, d.ProjectID)
	d.Traceparent = Traceparent(ctx)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertDebouncePending")
	defer span.End()

	if d.ID == "" {
		d.ID = domain.NewIDString()
	}

	// One INSERT ... ON CONFLICT, so a pending row the poller or the sweep deletes
	// while this runs is inserted again rather than lost (specs/debounce). A
	// trigger identical to the pending one leaves the row as it is.
	query := `
		WITH upserted AS (
			INSERT INTO debounce_pending AS p (id, job_id, project_id, environment_id, debounce_key, payload, tags, priority, concurrency_key, ttl_secs, triggered_by, created_by, fire_at, traceparent)
			VALUES ($1, $2, $3, (SELECT j.environment_id FROM jobs j WHERE j.id = $2), $4, $5::jsonb, $6::jsonb, $7, $8, $9, $10, $11,
			        CASE WHEN $13::bigint > 0 THEN now() + $13::bigint * interval '1 millisecond' ELSE $12 END, $14)
			ON CONFLICT (job_id, debounce_key) DO UPDATE
			SET payload = EXCLUDED.payload,
			    tags = EXCLUDED.tags,
			    priority = EXCLUDED.priority,
			    concurrency_key = EXCLUDED.concurrency_key,
			    ttl_secs = EXCLUDED.ttl_secs,
			    triggered_by = EXCLUDED.triggered_by,
			    created_by = EXCLUDED.created_by,
			    fire_at = EXCLUDED.fire_at,
			    traceparent = EXCLUDED.traceparent
			WHERE p.project_id = EXCLUDED.project_id
			  AND ROW(p.payload, p.tags, p.priority, p.concurrency_key, p.ttl_secs, p.triggered_by, p.created_by, p.fire_at)
			      IS DISTINCT FROM
			      ROW(EXCLUDED.payload, EXCLUDED.tags, EXCLUDED.priority, EXCLUDED.concurrency_key, EXCLUDED.ttl_secs, EXCLUDED.triggered_by, EXCLUDED.created_by, EXCLUDED.fire_at)
			RETURNING id, created_at, fire_at
		),
		stored AS (
			SELECT id, created_at, fire_at FROM upserted
			UNION ALL
			SELECT id, created_at, fire_at
			FROM debounce_pending
			WHERE job_id = $2
			  AND debounce_key = $4
			  AND project_id = $3
			  AND NOT EXISTS (SELECT 1 FROM upserted)
			LIMIT 1
		)`
	args := []any{
		d.ID, d.JobID, d.ProjectID, d.DebounceKey, d.Payload, d.Tags,
		d.Priority, nilIfEmpty(d.ConcurrencyKey), d.TTLSecs, d.TriggeredBy, nilIfEmpty(d.CreatedBy), d.FireAt, d.Window.Milliseconds(),
		nilIfEmpty(d.Traceparent),
	}
	if len(d.Asked) > 0 {
		query += triggerBufferedEffect("jsonb_build_object('debounced', true, 'fire_at', s.fire_at)", "$14", "$15")
		args = append(args, []byte(d.Asked))
	}
	query += ` SELECT id, created_at, fire_at FROM stored`

	err := q.db.QueryRow(ctx, query, args...).Scan(&d.ID, &d.CreatedAt, &d.FireAt)
	if err != nil {
		return fmt.Errorf("upsert debounce pending: %w", err)
	}
	return nil
}

// DueDebouncePage is the most triggers ListDueDebouncePending returns.
const DueDebouncePage = 100

// ListDueDebouncePending returns due pending triggers, except the held ones.
// Projects take turns, oldest trigger first, so one project's backlog does not
// keep another's triggers out of the page.
func (q *Queries) ListDueDebouncePending(ctx context.Context, held HeldDebounces) ([]domain.DebouncePending, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDueDebouncePending")
	defer span.End()

	// Only ids are ranked, so a long backlog is sorted without its payloads.
	query := `
		WITH ranked AS (
			SELECT id, fire_at, created_at,
			       row_number() OVER (PARTITION BY project_id ORDER BY fire_at ASC, created_at ASC, id ASC) AS project_rank
			FROM debounce_pending
			WHERE fire_at <= NOW()
			  AND project_id <> ALL(COALESCE($1::uuid[], '{}'))
			  AND job_id <> ALL(COALESCE($2::uuid[], '{}'))
			  AND id <> ALL(COALESCE($3::uuid[], '{}'))
		), page AS (
			SELECT id, project_rank
			FROM ranked
			ORDER BY project_rank ASC, fire_at ASC, created_at ASC, id ASC
			LIMIT $4
		)
		SELECT d.id, d.job_id, d.project_id, d.debounce_key, d.payload, d.tags, d.priority, d.concurrency_key, d.ttl_secs, d.triggered_by, d.created_by, d.fire_at, d.created_at, COALESCE(d.traceparent, '')
		FROM page
		JOIN debounce_pending d ON d.id = page.id
		ORDER BY page.project_rank ASC, d.fire_at ASC, d.created_at ASC, d.id ASC`

	rows, err := q.db.Query(ctx, query, held.ProjectIDs, held.JobIDs, held.IDs, DueDebouncePage)
	if err != nil {
		return nil, fmt.Errorf("list due debounce pending: %w", err)
	}
	defer rows.Close()

	items := make([]domain.DebouncePending, 0, 16)
	for rows.Next() {
		d, scanErr := scanDebouncePending(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list due debounce pending scan: %w", scanErr)
		}
		items = append(items, *d)
	}
	return items, rows.Err()
}

func (q *Queries) DeleteDebouncePending(ctx context.Context, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteDebouncePending")
	defer span.End()

	_, err := q.db.Exec(ctx, `DELETE FROM debounce_pending WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete debounce pending: %w", err)
	}
	return nil
}

// ClaimDueDebouncePending locks a due pending trigger and returns it. The lock
// lasts as long as the surrounding transaction, so a caller that creates the run
// must claim, insert and complete in one transaction.
func (q *Queries) ClaimDueDebouncePending(ctx context.Context, id string) (*domain.DebouncePending, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimDueDebouncePending")
	defer span.End()

	row := q.db.QueryRow(ctx, `
		SELECT id, job_id, project_id, debounce_key, payload, tags, priority, concurrency_key, ttl_secs, triggered_by, created_by, fire_at, created_at, COALESCE(traceparent, '')
		FROM debounce_pending
		WHERE id = $1
		  AND fire_at <= NOW()
		FOR UPDATE
	`, id)
	d, err := scanDebouncePending(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("claim due debounce pending: %w", err)
	}
	return d, true, nil
}

// ClaimDueDebouncePendingInTx is ClaimDueDebouncePending on the given transaction.
func (q *Queries) ClaimDueDebouncePendingInTx(ctx context.Context, tx DBTX, id string) (*domain.DebouncePending, bool, error) {
	return q.withDB(tx).ClaimDueDebouncePending(ctx, id)
}

// CompleteDebouncePendingInTx is CompleteDebouncePending on the given transaction.
func (q *Queries) CompleteDebouncePendingInTx(ctx context.Context, tx DBTX, id string, fireAt time.Time) (bool, error) {
	return q.withDB(tx).CompleteDebouncePending(ctx, id, fireAt)
}

func (q *Queries) CompleteDebouncePending(ctx context.Context, id string, fireAt time.Time) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteDebouncePending")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		DELETE FROM debounce_pending
		WHERE id = $1
		  AND fire_at = $2
	`, id, fireAt)
	if err != nil {
		return false, fmt.Errorf("complete debounce pending: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// RescheduleDebouncePending puts a pending trigger off by delay, unless a newer one replaced it.
func (q *Queries) RescheduleDebouncePending(ctx context.Context, id string, oldFireAt time.Time, delay time.Duration) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RescheduleDebouncePending")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		UPDATE debounce_pending
		SET fire_at = now() + $3::bigint * interval '1 millisecond'
		WHERE id = $1
		  AND fire_at = $2
	`, id, oldFireAt, delay.Milliseconds())
	if err != nil {
		return false, fmt.Errorf("reschedule debounce pending: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

func (q *Queries) InsertDebouncePendingIfAbsent(ctx context.Context, d *domain.DebouncePending) (bool, error) {
	q = q.forRecord(ctx, d.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertDebouncePendingIfAbsent")
	defer span.End()

	if d.ID == "" {
		d.ID = domain.NewIDString()
	}
	tag, err := q.db.Exec(ctx, `
		INSERT INTO debounce_pending (id, job_id, project_id, environment_id, debounce_key, payload, tags, priority, concurrency_key, ttl_secs, triggered_by, created_by, fire_at, traceparent)
		VALUES ($1, $2, $3, (SELECT j.environment_id FROM jobs j WHERE j.id = $2), $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (job_id, debounce_key) DO NOTHING
	`, d.ID, d.JobID, d.ProjectID, d.DebounceKey, d.Payload, d.Tags,
		d.Priority, nilIfEmpty(d.ConcurrencyKey), d.TTLSecs, d.TriggeredBy, nilIfEmpty(d.CreatedBy), d.FireAt, nilIfEmpty(d.Traceparent),
	)
	if err != nil {
		return false, fmt.Errorf("insert debounce pending if absent: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

func scanDebouncePending(row pgx.Row) (*domain.DebouncePending, error) {
	var d domain.DebouncePending
	var concurrencyKey *string
	var createdBy *string
	var tags []byte
	err := row.Scan(
		&d.ID, &d.JobID, &d.ProjectID, &d.DebounceKey, &d.Payload, &tags,
		&d.Priority, &concurrencyKey, &d.TTLSecs, &d.TriggeredBy, &createdBy, &d.FireAt, &d.CreatedAt, &d.Traceparent,
	)
	if err != nil {
		return nil, err
	}
	if concurrencyKey != nil {
		d.ConcurrencyKey = *concurrencyKey
	}
	if createdBy != nil {
		d.CreatedBy = *createdBy
	}
	if len(tags) > 0 {
		d.Tags = tags
	}
	return &d, nil
}

func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// DebounceStore defines debounce operations for the scheduler.
type DebounceStore interface {
	ListDueDebouncePending(ctx context.Context, held HeldDebounces) ([]domain.DebouncePending, error)
	// The claim, the run and the delete of a due trigger commit together.
	WithTx(ctx context.Context, fn func(context.Context, DBTX) error) error
	ClaimDueDebouncePendingInTx(ctx context.Context, tx DBTX, id string) (*domain.DebouncePending, bool, error)
	CompleteDebouncePendingInTx(ctx context.Context, tx DBTX, id string, fireAt time.Time) (bool, error)
	RescheduleDebouncePending(ctx context.Context, id string, oldFireAt time.Time, delay time.Duration) (bool, error)
	GetJobScoped(ctx context.Context, scope TenantScope, id string) (*domain.Job, error)
	GetRunScoped(ctx context.Context, scope TenantScope, id string) (*domain.JobRun, error)
	GetProjectQuota(ctx context.Context, scope ProjectScope) (*ProjectQuota, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error)
	TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error)
	ReleaseAdvisoryLock(ctx context.Context, lockID int64) error
}

// HeldDebounces names the due triggers a fire pass has put off until the next
// pass: all of a project's, all of a job's, or single ones by id.
type HeldDebounces struct {
	ProjectIDs []string
	JobIDs     []string
	IDs        []string
}

// Merge adds what other holds.
func (h *HeldDebounces) Merge(other HeldDebounces) {
	h.ProjectIDs = append(h.ProjectIDs, other.ProjectIDs...)
	h.JobIDs = append(h.JobIDs, other.JobIDs...)
	h.IDs = append(h.IDs, other.IDs...)
}

// BatchStore defines batch buffer operations for the scheduler.
type BatchStore interface {
	ListFlushableBatches(ctx context.Context, held HeldBatches) ([]FlushableBatch, error)
	// The drain of the buffered items and the run that carries them commit together.
	WithTx(ctx context.Context, fn func(context.Context, DBTX) error) error
	DrainBatchBufferInTx(ctx context.Context, tx DBTX, jobID, batchKey string, limit int) ([]domain.BatchBufferItem, error)
	GetJobScoped(ctx context.Context, scope TenantScope, id string) (*domain.Job, error)
	GetProjectQuota(ctx context.Context, scope ProjectScope) (*ProjectQuota, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error)
	TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error)
	ReleaseAdvisoryLock(ctx context.Context, lockID int64) error
}

// FlushableBatch identifies a batch group that is ready to be flushed.
type FlushableBatch struct {
	JobID     string    `json:"job_id"`
	ProjectID string    `json:"project_id"`
	BatchKey  string    `json:"batch_key"`
	ItemCount int       `json:"item_count"`
	OldestAt  time.Time `json:"oldest_at"`
}

// HeldBatches names the due batches a flush pass has put off until the next
// pass: all of a project's, all of a job's, or single ones by job and key. JobIDs
// and BatchKeys are pairs.
type HeldBatches struct {
	ProjectIDs  []string
	WholeJobIDs []string
	JobIDs      []string
	BatchKeys   []string
}

// HoldProject puts off every batch of the project.
func (h *HeldBatches) HoldProject(projectID string) {
	h.ProjectIDs = append(h.ProjectIDs, projectID)
}

// HoldJob puts off every batch of the job.
func (h *HeldBatches) HoldJob(jobID string) {
	h.WholeJobIDs = append(h.WholeJobIDs, jobID)
}

// HoldBatch puts off one batch.
func (h *HeldBatches) HoldBatch(batch FlushableBatch) {
	h.JobIDs = append(h.JobIDs, batch.JobID)
	h.BatchKeys = append(h.BatchKeys, batch.BatchKey)
}
