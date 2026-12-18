package store

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// RetryableWriteError reports whether a write that failed with err is worth making again. The
// result of a call lives only in the process that made it until the move of its run commits:
// dropping it on an error the database gets over leaves the run to the reaper, which repeats or
// dead-letters work that succeeded.
//
// A connection that closed counts, with or without a word from the server. The write may have
// committed before that, so this is for writes whose repeat changes nothing: a move of a run is
// fenced on its state and claim, and a repeat of one that happened succeeds (MoveRuns).
func RetryableWriteError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if pgconn.Timeout(err) || pgconn.SafeToRetry(err) {
		return true
	}

	pgErr, answered := errors.AsType[*pgconn.PgError](err)
	if !answered {
		return !errors.Is(err, context.Canceled) && errors.Is(ClassifyDBError(err), ErrDBUnavailable)
	}

	switch pgErr.Code {
	case "25006", // read_only_sql_transaction: a primary that a failover demoted
		"25P02", // in_failed_sql_transaction
		"40P01", // deadlock_detected
		"53100", // disk_full
		"53200", // out_of_memory, which includes a full lock table
		"53300", // too_many_connections
		"53400", // configuration_limit_exceeded
		"55P03", // lock_not_available
		"57014", // query_canceled
		"57P01", // admin_shutdown
		"57P02", // crash_shutdown
		"57P03": // cannot_connect_now
		return true
	default:
		return strings.HasPrefix(pgErr.Code, "08")
	}
}

// RefusedValue reports whether the database refused a value of the write, which it will refuse
// again: a class 22 error, such as a document that jsonb cannot hold.
func RefusedValue(err error) bool {
	pgErr, answered := errors.AsType[*pgconn.PgError](err)
	return answered && strings.HasPrefix(pgErr.Code, "22")
}
