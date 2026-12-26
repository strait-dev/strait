package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// RecordChain names one chain: a project's, or the platform chain that holds the
// entries of actions with no project. The zero value names nothing and is
// refused.
type RecordChain struct {
	// key is the project_id the chain's rows carry.
	key string
}

// ProjectRecordChain is the chain of the scope's project.
func ProjectRecordChain(_ context.Context, scope ProjectScope) (RecordChain, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return RecordChain{}, fmt.Errorf("record chain: %w", err)
	}
	return RecordChain{key: uuid.MustParse(projectID).String()}, nil
}

// ProjectID is the chain's project, and "" for the platform chain.
func (c RecordChain) ProjectID() string { return auditProjectID(c.key) }

// inRecordChainScope runs fn, on a transaction, with the scope the chain's rows
// belong to: its project, or every project for the platform chain, whose rows
// carry none.
func (q *Queries) inRecordChainScope(ctx context.Context, chain RecordChain, fn func(*Queries) error) error {
	if chain.ProjectID() == "" {
		return q.inPlatformScope(ctx, func() error { return fn(q) })
	}
	return fn(q.boundTo(chain.ProjectID()))
}

// ListRecordChains returns every chain that has had an entry, except those of
// soft-deleted and purged projects. Their settings read as the defaults, which
// could trim entries the project asked to keep, and a purged project's chain is
// removed whole by PurgeRecordBatch.
func (q *Queries) ListRecordChains(ctx context.Context, system SystemScope) ([]RecordChain, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRecordChains")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list record chains: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT h.project_id::text FROM record_heads h
		WHERE h.last_seq > 0 AND `+liveProject("h.project_id")+`
		  AND NOT EXISTS (SELECT 1 FROM project_tombstones t WHERE t.project_id = h.project_id)
		ORDER BY h.project_id`)
	if err != nil {
		return nil, fmt.Errorf("list record chains: %w", err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list record chains: %w", err)
	}
	chains := make([]RecordChain, len(keys))
	for i, key := range keys {
		chains[i] = RecordChain{key: key}
	}
	return chains, nil
}

// RecordTrim is what one TrimRecordChain removed.
type RecordTrim struct {
	// Deleted is the number of entries removed.
	Deleted int64
	// AnchorSeq is the seq of the last removed entry, which verification of the
	// surviving chain starts after.
	AnchorSeq int64
}

// TrimRecordChain removes the oldest entries of a chain: the longest run from
// the start whose entries were all written before cutoff and are under no legal
// hold. An entry written exactly at cutoff stays. In the same transaction it
// records a retention anchor with the hash of the last removed entry and appends
// an audit.retention_trimmed entry, so the surviving chain still verifies and
// shows that a trim happened. The database refuses to remove an entry younger
// than one year.
//
//nolint:gocognit,maintidx // One transaction: pick the prefix, write its anchor and delete it.
func (q *Queries) TrimRecordChain(ctx context.Context, chain RecordChain, cutoff time.Time) (RecordTrim, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TrimRecordChain")
	defer span.End()

	if chain.key == "" {
		return RecordTrim{}, fmt.Errorf("trim record chain: %w", ErrMissingScope)
	}
	var trim RecordTrim
	trimChain := func(tx *Queries) error {
		// The head lock keeps appends, rotations and other trims out until the
		// anchor, the delete and the marker entry commit together.
		head, err := tx.lockRecordHead(ctx, chain.key)
		if err != nil {
			return err
		}

		var through int64
		if err := tx.db.QueryRow(ctx, `
			SELECT LEAST(
				COALESCE(
					(SELECT MIN(seq) - 1 FROM record_entries WHERE project_id = $1::uuid AND created_at >= $2),
					(SELECT MAX(seq) FROM record_entries WHERE project_id = $1::uuid),
					0),
				(SELECT MIN(COALESCE(from_seq, 1)) - 1 FROM record_legal_holds
				 WHERE project_id = $1::uuid AND released_at IS NULL)
			)`, chain.key, cutoff).Scan(&through); err != nil {
			return fmt.Errorf("find trim boundary: %w", err)
		}

		tail := recordTail{seq: through, keyEpoch: head.keyEpoch}
		err = tx.db.QueryRow(ctx, `SELECT entry_hash FROM record_entries WHERE project_id = $1::uuid AND seq = $2`,
			chain.key, through).Scan(&tail.hash)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read trim boundary: %w", err)
		}

		key, err := tx.signingKeyForHead(ctx, chain.ProjectID(), head)
		if err != nil {
			return err
		}
		if err := tx.insertRecordCheckpoint(ctx, chain.key, recordCheckpointRetention, tail, key); err != nil {
			return err
		}
		var deleted int64
		if err := tx.db.QueryRow(ctx, `SELECT record_trim($1::uuid, $2)`, chain.key, through).Scan(&deleted); err != nil {
			return fmt.Errorf("delete trimmed entries: %w", err)
		}

		details, err := json.Marshal(map[string]any{
			"deleted_count":  deleted,
			"trimmed_before": cutoff.UTC().Format(time.RFC3339),
			"anchor_seq":     through,
			"anchor_hash":    tail.hash,
		})
		if err != nil {
			return fmt.Errorf("encode trim details: %w", err)
		}
		if err := tx.AppendAuditEvents(ctx, &domain.AuditEvent{
			ProjectID:    chain.ProjectID(),
			ActorID:      auditSystemActor,
			ActorType:    auditSystemActor,
			Action:       domain.AuditActionRetentionTrimmed,
			ResourceType: "record",
			ResourceID:   fmt.Sprintf("seq-%d", through),
			Details:      details,
		}); err != nil {
			return fmt.Errorf("record the trim: %w", err)
		}
		trim = RecordTrim{Deleted: deleted, AnchorSeq: through}
		return nil
	}
	err := q.withTxInheritKeys(ctx, func(tx *Queries) error {
		// The database removes nothing outside the transaction's scope.
		return tx.inRecordChainScope(ctx, chain, trimChain)
	})
	if err != nil {
		return RecordTrim{}, fmt.Errorf("trim record chain: %w", err)
	}
	return trim, nil
}
