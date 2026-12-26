package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// PartitionExists returns true when the given partition relation is
// present in pg_class.
func (q *Queries) PartitionExists(ctx context.Context, name string) (bool, error) {
	var present bool
	err := q.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = $1 AND relkind = 'r')`, name,
	).Scan(&present)
	if err != nil {
		return false, fmt.Errorf("check partition %s: %w", name, err)
	}
	return present, nil
}

func (q *Queries) ListOutboxHistoryPartitions(ctx context.Context) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxHistoryPartitions")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class p ON p.oid = i.inhparent
		WHERE p.relname = 'enqueue_outbox_history'
		ORDER BY c.relname
	`)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("list outbox history partitions: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

func (q *Queries) PartitionRowCount(ctx context.Context, partition string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PartitionRowCount")
	defer span.End()

	quoted, err := SafeQuoteIdent(partition)
	if err != nil {
		return 0, fmt.Errorf("partition row count: %w", err)
	}
	var count int64
	if err := q.db.QueryRow(ctx, "SELECT COUNT(*) FROM "+quoted).Scan(&count); err != nil {
		return 0, fmt.Errorf("partition row count %s: %w", partition, err)
	}
	return count, nil
}

// PartitionEstimatedRowCount returns the estimated row count from
// pg_stat_user_tables for the given partition. The estimate may be stale
// but is safe for skipping obviously non-empty partitions before a more
// expensive COUNT(*).
func (q *Queries) PartitionEstimatedRowCount(ctx context.Context, partition string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PartitionEstimatedRowCount")
	defer span.End()

	var est int64
	err := q.db.QueryRow(ctx, `
		SELECT COALESCE(n_live_tup, 0)
		FROM pg_stat_user_tables
		WHERE relname = $1`, partition).Scan(&est)
	if err != nil {
		return 0, fmt.Errorf("partition estimated row count %s: %w", partition, err)
	}
	return est, nil
}

// DropPartitionWithTimeout drops the named partition inside a transaction
// using SET LOCAL lock_timeout so the timeout does not leak to other pool
// connections.
func (q *Queries) DropPartitionWithTimeout(ctx context.Context, partition string, timeout time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DropPartitionWithTimeout")
	defer span.End()

	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return errors.New("drop partition: db does not support transactions")
	}
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return fmt.Errorf("drop partition begin tx: %w", err)
	}
	defer rollbackTx(ctx, tx)

	ms := timeout.Milliseconds()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", ms)); err != nil {
		return fmt.Errorf("drop partition set lock_timeout: %w", err)
	}

	if _, err := SafeQuoteIdent(partition); err != nil {
		return fmt.Errorf("drop partition: invalid name %q: %w", partition, err)
	}

	// Verify the target is actually a managed history partition before dropping,
	// mirroring DropPartitionIfEmptyWithTimeout. Without this guard, any identifier
	// that passes SafeQuoteIdent would be droppable, so a future caller wiring an
	// untrusted name to this method could drop arbitrary tables.
	var isKnownChild bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM pg_inherits i
			JOIN pg_class c ON c.oid = i.inhrelid
			JOIN pg_class p ON p.oid = i.inhparent
			WHERE c.relname = $1
			  AND p.relname = 'enqueue_outbox_history'
		)`, partition).Scan(&isKnownChild); err != nil {
		return fmt.Errorf("drop partition verify parent %s: %w", partition, err)
	}
	if !isKnownChild {
		return fmt.Errorf("drop partition %s: not a managed history partition", partition)
	}

	if _, err := tx.Exec(ctx, "SELECT outbox_drop_partition($1)", partition); err != nil {
		return fmt.Errorf("drop partition %s: %w", partition, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("drop partition commit: %w", err)
	}
	return nil
}

// DropPartitionIfEmptyWithTimeout locks, verifies, counts, and drops a
// known history partition in one transaction. This avoids the TOCTOU race
// where a writer inserts into a partition between a separate COUNT(*) and
// DROP TABLE.
//
//nolint:cyclop,gocyclo,maintidx // Lock, verify, count and drop have to share one transaction.
func (q *Queries) DropPartitionIfEmptyWithTimeout(ctx context.Context, partition string, timeout time.Duration) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DropPartitionIfEmptyWithTimeout")
	defer span.End()

	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return false, errors.New("drop empty partition: db does not support transactions")
	}
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("drop empty partition begin tx: %w", err)
	}
	defer rollbackTx(ctx, tx)

	ms := timeout.Milliseconds()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", ms)); err != nil {
		return false, fmt.Errorf("drop empty partition set lock_timeout: %w", err)
	}

	quoted, err := SafeQuoteIdent(partition)
	if err != nil {
		return false, fmt.Errorf("drop empty partition: invalid name %q: %w", partition, err)
	}

	if _, err := tx.Exec(ctx, "LOCK TABLE "+quoted+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		return false, fmt.Errorf("drop empty partition lock %s: %w", partition, err)
	}

	var isKnownChild bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM pg_inherits i
			JOIN pg_class c ON c.oid = i.inhrelid
			JOIN pg_class p ON p.oid = i.inhparent
			WHERE c.relname = $1
			  AND p.relname = 'enqueue_outbox_history'
		)`, partition).Scan(&isKnownChild); err != nil {
		return false, fmt.Errorf("drop empty partition verify parent %s: %w", partition, err)
	}
	if !isKnownChild {
		return false, fmt.Errorf("drop empty partition %s: not a managed history partition", partition)
	}

	// Row level security would hide the rows of another scope, and a full partition would look empty.
	if err := q.withDB(tx).EnterPlatformScope(ctx); err != nil {
		return false, fmt.Errorf("drop empty partition %s: %w", partition, err)
	}
	var count int64
	if err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM "+quoted).Scan(&count); err != nil {
		return false, fmt.Errorf("drop empty partition count %s: %w", partition, err)
	}
	if count > 0 {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("drop empty partition commit after non-empty count: %w", err)
		}
		return false, nil
	}

	if _, err := tx.Exec(ctx, "SELECT outbox_drop_partition($1)", partition); err != nil {
		return false, fmt.Errorf("drop empty partition %s: %w", partition, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("drop empty partition commit: %w", err)
	}
	return true, nil
}
