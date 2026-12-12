package worker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// isRetryablePostgresError reports whether a terminal move that failed with err
// is worth writing again. The result of a run the endpoint already finished lives
// only in this process until that write commits: dropping it on an error the
// database gets over leaves the run to the reaper, which retries or dead-letters
// work that succeeded. Writing a move again is safe because the move is fenced.
func isRetryablePostgresError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if pgconn.Timeout(err) || pgconn.SafeToRetry(err) {
		return true
	}

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		// No server answered a connection that was never made, so nothing was sent.
		var connectErr *pgconn.ConnectError
		return errors.As(err, &connectErr) && !errors.Is(err, context.Canceled)
	}

	switch pgErr.Code {
	case "25P02", // in_failed_sql_transaction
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
		return len(pgErr.Code) >= 2 && pgErr.Code[:2] == "08"
	}
}
