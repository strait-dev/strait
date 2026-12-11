package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func uniqueJobIDs(entries []OutboxEntry) []string {
	seen := make(map[string]struct{}, len(entries))
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if _, ok := seen[e.JobID]; ok {
			continue
		}
		seen[e.JobID] = struct{}{}
		out = append(out, e.JobID)
	}
	return out
}

// Transactional outbox primitive.
//
// Callers that have their own DB transaction can write an OutboxEntry
// to the enqueue_outbox table as part of that transaction, guaranteeing
// atomic commit of user state and enqueue intent. The scheduler's
// OutboxFlusher then turns those rows into runs asynchronously; one
// flusher at a time owns the outbox.

// OutboxEntry describes a future enqueue.
type OutboxEntry struct {
	ID             string
	ProjectID      string
	JobID          string
	Payload        json.RawMessage
	Metadata       map[string]any
	IdempotencyKey string
	ScheduledAt    *time.Time
	Priority       int
}

// ErrOutboxJobNotFound is returned by WriteOutboxInTx when a job_id
// in the entry batch does not exist in the jobs table.
var ErrOutboxJobNotFound = errors.New("outbox: job not found")

// WriteOutboxInTx inserts outbox entries within the caller's transaction.
// Auto-generates IDs if unset; idempotent on primary-key conflict so the
// caller's retry loop doesn't double-write. Validates that every
// referenced job_id exists.
func WriteOutboxInTx(ctx context.Context, tx pgx.Tx, entries []OutboxEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if err := prepareOutboxEntries(entries); err != nil {
		return err
	}
	if err := checkOutboxJobs(ctx, tx, uniqueJobIDs(entries)); err != nil {
		return err
	}
	return insertOutboxEntries(ctx, tx, entries)
}

// prepareOutboxEntries gives each entry an id and refuses one without a project or a job.
func prepareOutboxEntries(entries []OutboxEntry) error {
	for i := range entries {
		if entries[i].ID == "" {
			entries[i].ID = uuid.Must(uuid.NewV7()).String()
		}
		if entries[i].ProjectID == "" {
			return fmt.Errorf("outbox entry %d: project_id required", i)
		}
		if entries[i].JobID == "" {
			return fmt.Errorf("outbox entry %d: job_id required", i)
		}
	}
	return nil
}

// checkOutboxJobs validates that all the job ids exist, in a single round trip.
func checkOutboxJobs(ctx context.Context, tx pgx.Tx, jobIDs []string) error {
	rows, err := tx.Query(ctx, `SELECT id FROM jobs WHERE id = ANY($1)`, jobIDs)
	if err != nil {
		return fmt.Errorf("validate job_ids: %w", err)
	}
	defer rows.Close()
	found := make(map[string]struct{}, len(jobIDs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return fmt.Errorf("scan job_id: %w", err)
		}
		found[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("validate job_ids: %w", err)
	}
	for _, jid := range jobIDs {
		if _, ok := found[jid]; !ok {
			return fmt.Errorf("%w: %s", ErrOutboxJobNotFound, jid)
		}
	}
	return nil
}

func insertOutboxEntries(ctx context.Context, tx pgx.Tx, entries []OutboxEntry) error {
	const sql = `
		INSERT INTO enqueue_outbox (
			id, project_id, environment_id, job_id, payload, metadata,
			idempotency_key, scheduled_at, priority, created_at
		) VALUES (
			$1, $2, (SELECT j.environment_id FROM jobs j WHERE j.id = $3), $3, $4, $5::jsonb, $6, $7, $8, NOW()
		)
		ON CONFLICT (id) DO NOTHING`
	var batch pgx.Batch
	for _, e := range entries {
		metaBytes, err := json.Marshal(e.Metadata)
		if err != nil {
			return fmt.Errorf("marshal metadata: %w", err)
		}
		if len(e.Metadata) == 0 {
			metaBytes = []byte("{}")
		}
		batch.Queue(sql,
			e.ID, e.ProjectID, e.JobID, jsonBytes(e.Payload), metaBytes,
			nullableString(e.IdempotencyKey), e.ScheduledAt, e.Priority,
		)
	}
	results := tx.SendBatch(ctx, &batch)
	for i := range entries {
		_, err := results.Exec()
		if err != nil {
			_ = results.Close()
			return fmt.Errorf("write outbox entry %s: %w", entries[i].ID, err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("write outbox batch: %w", err)
	}
	return nil
}

// jsonBytes returns nil when the payload is empty, so the INSERT binds
// SQL NULL rather than the string "null".
func jsonBytes(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}
