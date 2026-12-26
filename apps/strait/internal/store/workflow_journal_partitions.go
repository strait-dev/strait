package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
)

// The journal of workflow runs, workflow_run_steps, has one partition for each UTC day of run ids, and a default
// partition for a run id no day covers. A run's rows go with the run (runDeleteSQL), so a day ends empty once every
// run of it is deleted, and only then is it dropped. The migration made the first days; the server makes the later
// ones ahead of time. A day whose run ids already have rows in the default partition is not made: PostgreSQL cannot
// attach a partition over them, and those rows stay in the default partition until their runs are deleted.

const workflowJournalPartitionPrefix = "workflow_run_steps_p"

// EnsureWorkflowJournalPartitions creates the day partitions of the journal from the day of from through days more.
func (q *Queries) EnsureWorkflowJournalPartitions(ctx context.Context, system SystemScope, from time.Time, days int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnsureWorkflowJournalPartitions")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("create journal partitions: %w", err)
	}
	return q.ensureDayPartitions(ctx, journalDays, from, days)
}

var journalDays = dayPartitions{
	prefix:         workflowJournalPartitionPrefix,
	defaultHasRows: `SELECT EXISTS (SELECT 1 FROM workflow_run_steps_default WHERE run_id >= $1 AND run_id < $2)`,
	addDay:         `SELECT workflow_run_steps_add_partition($1::date, $2::uuid, $3::uuid)`,
	what:           "journal",
}

// DropEmptyWorkflowJournalPartitions drops the day partitions of the journal whose day ended before endedBefore and
// that hold no row, and returns how many it dropped.
//
// A drop locks the parent, so it takes the parent first and the day after it, in the order a save takes them: a
// lock on the day alone would wait for a save that holds the parent, while the save waits for the day. It locks the
// parent alone (LOCK TABLE ONLY): LOCK TABLE of a partitioned table also locks every partition, so the drop of one
// day would wait for a reader of any other. DROP TABLE of a partition needs ACCESS EXCLUSIVE on the parent, and
// DETACH PARTITION CONCURRENTLY cannot run in the transaction that checks the day is empty, so saves still wait for
// the drop. The locks are waited for at most journalDropLockWait, so saves stall no longer than that; a day that
// cannot be locked in time is left for the next pass. A full day is skipped before any lock.
func (q *Queries) DropEmptyWorkflowJournalPartitions(ctx context.Context, system SystemScope, endedBefore time.Time) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DropEmptyWorkflowJournalPartitions")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("drop journal partitions: %w", err)
	}
	names, err := q.listWorkflowJournalPartitions(ctx)
	if err != nil {
		return 0, err
	}
	dropped := 0
	for _, name := range names {
		day, err := time.Parse("20060102", strings.TrimPrefix(name, workflowJournalPartitionPrefix))
		if err != nil || day.AddDate(0, 0, 1).After(endedBefore) {
			continue
		}
		table := pgx.Identifier{name}.Sanitize()
		var full bool
		if err := q.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+table+")").Scan(&full); err != nil {
			return dropped, fmt.Errorf("check journal partition %s: %w", name, err)
		}
		if full {
			continue
		}
		gone, err := q.dropEmptyJournalDay(ctx, name, table)
		if err != nil {
			return dropped, err
		}
		if gone {
			dropped++
		}
	}
	return dropped, nil
}

// journalDropLockWait is the longest a drop waits for the lock of the journal; saves wait behind it that long.
const journalDropLockWait = "1s"

// dropEmptyJournalDay drops one day partition if it is still empty under the locks. A lock it does not get in
// time is no error: the day stays for the next pass.
func (q *Queries) dropEmptyJournalDay(ctx context.Context, name, table string) (bool, error) {
	gone := false
	// The platform scope: row level security would hide the rows of another, and a full day would look empty.
	err := q.asPlatform(ctx, func(tx *Queries) error {
		if _, err := tx.db.Exec(ctx, "SET LOCAL lock_timeout = '"+journalDropLockWait+"'"); err != nil {
			return fmt.Errorf("set lock timeout: %w", err)
		}
		if _, err := tx.db.Exec(ctx,
			"LOCK TABLE ONLY public.workflow_run_steps, "+table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
			return fmt.Errorf("lock journal partition: %w", err)
		}
		var full bool
		if err := tx.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+table+")").Scan(&full); err != nil {
			return fmt.Errorf("check journal partition: %w", err)
		}
		if full {
			return nil
		}
		if _, err := tx.db.Exec(ctx, `SELECT workflow_run_steps_drop_partition($1)`, name); err != nil {
			return fmt.Errorf("drop journal partition: %w", err)
		}
		gone = true
		return nil
	})
	if isLockTimeout(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("drop journal partition %s: %w", name, err)
	}
	return gone, nil
}

func (q *Queries) listWorkflowJournalPartitions(ctx context.Context) ([]string, error) {
	rows, err := q.db.Query(ctx, `
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'public.workflow_run_steps'::regclass AND c.relname LIKE 'workflow\_run\_steps\_p%'
		ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("list journal partitions: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list journal partitions: %w", err)
	}
	return names, nil
}

// isLockTimeout reports whether err is a lock_timeout that ran out.
func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgLockNotAvailable
}
