package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ListPurgedRecordChains returns the purged projects whose Record can be removed
// now: the database saw them deleted for the revive window, no legal hold covers
// them, and something of the Record is left. record_purge_project holds the same
// conditions and refuses without them.
func (q *Queries) ListPurgedRecordChains(ctx context.Context, system SystemScope) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPurgedRecordChains")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list purged record chains: %w", err)
	}
	var ids []string
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		rows, err := tq.db.Query(ctx, `
			SELECT t.project_id::text FROM project_tombstones t
			WHERE t.purged_at IS NOT NULL AND t.deleted_at <= now() - interval '29 days'
			  AND NOT EXISTS (
				SELECT 1 FROM record_legal_holds h WHERE h.project_id = t.project_id AND h.released_at IS NULL)
			  AND (EXISTS (SELECT 1 FROM record_heads h WHERE h.project_id = t.project_id)
				OR EXISTS (SELECT 1 FROM audit_signing_keys k WHERE k.project_id = t.project_id)
				OR EXISTS (SELECT 1 FROM audit_events_deadletter d WHERE d.project_id = t.project_id))
			ORDER BY t.deleted_at, t.project_id`)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list purged record chains: %w", err)
	}
	return ids, nil
}

// PurgeRecordBatch removes up to limit entries of a purged project's chain. The
// batch that empties it removes the rest of the Record and, in the same
// transaction, appends an audit.record_purged entry to the platform chain with
// the seq and hash the chain ended at. The database refuses a project that has
// not finished its purge, and any role but strait_purge or the tables' owner, so
// this runs on a Queries of its own.
//
//nolint:gocognit,maintidx // One transaction: the last batch also removes the rest of the Record.
func (q *Queries) PurgeRecordBatch(ctx context.Context, scope ProjectScope, limit int) (PurgeBatch, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeRecordBatch")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return PurgeBatch{}, fmt.Errorf("purge record: %w", err)
	}
	var batch PurgeBatch
	err = q.withTxInheritKeys(ctx, func(tx *Queries) error {
		batch = PurgeBatch{}
		if err := tx.SetProjectContext(ctx, projectID); err != nil {
			return err
		}
		var (
			lastSeq  int64
			lastHash string
		)
		err := tx.db.QueryRow(ctx,
			`SELECT last_seq, last_hash FROM record_heads WHERE project_id = $1::uuid FOR UPDATE`,
			projectID).Scan(&lastSeq, &lastHash)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("lock record head: %w", err)
		}
		if err := tx.db.QueryRow(ctx, `SELECT record_purge_project($1::uuid, $2)`, projectID, limit).Scan(&batch.Deleted); err != nil {
			return fmt.Errorf("delete entries: %w", err)
		}
		batch.Done = batch.Deleted < int64(limit)
		if !batch.Done {
			return nil
		}

		details, err := json.Marshal(map[string]any{
			keyProjectID: projectID,
			"last_seq":   lastSeq,
			"last_hash":  lastHash,
		})
		if err != nil {
			return fmt.Errorf("encode purge details: %w", err)
		}
		// The platform chain is outside the project's scope.
		if err := tx.EnterPlatformScope(ctx); err != nil {
			return err
		}
		if err := tx.appendRecordEntries(ctx, []*domain.AuditEvent{{
			ActorID:      auditSystemActor,
			ActorType:    auditSystemActor,
			Action:       domain.AuditActionRecordPurged,
			ResourceType: "record",
			ResourceID:   projectID,
			Details:      details,
		}}); err != nil {
			return fmt.Errorf("record the purge: %w", err)
		}
		return nil
	})
	if err != nil {
		return PurgeBatch{}, fmt.Errorf("purge record: %w", err)
	}
	return batch, nil
}
