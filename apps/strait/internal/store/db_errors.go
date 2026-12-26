package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// Typed database failures. A caller tells "the database is busy or gone" from
// "this statement is wrong" with errors.Is, without reading SQLSTATE codes.
var (
	// ErrDBUnavailable means no usable connection: the server restarted or dropped the
	// connection, or it refused new ones. The outcome of the statement in flight is unknown.
	ErrDBUnavailable = errors.New("database unavailable")
	// ErrPoolTimeout means no connection became free before the caller's deadline.
	ErrPoolTimeout = errors.New("database pool timeout")
	// ErrStatementTimeout means a statement ran past statement_timeout.
	ErrStatementTimeout = errors.New("statement timeout")
	// ErrLockTimeout means a statement waited past lock_timeout for a lock.
	ErrLockTimeout = errors.New("lock timeout")
	// ErrIdleInTransactionTimeout means the server ended the session because a
	// transaction sat idle past idle_in_transaction_session_timeout.
	ErrIdleInTransactionTimeout = errors.New("idle in transaction timeout")
	// ErrTransactionUnsupported means a transaction was requested on a database
	// handle that cannot start one, such as a test fake.
	ErrTransactionUnsupported = errors.New("db does not support transactions")
	// ErrTooManyBindParameters means a statement carried more bind parameters than
	// the Postgres wire protocol allows (MaxBindParameters). Split the rows into chunks.
	ErrTooManyBindParameters = errors.New("too many bind parameters")
)

// MaxBindParameters is the most bind parameters one statement can carry: the
// extended protocol counts them in 16 bits.
const MaxBindParameters = 1<<16 - 1

// classifiedError reports a typed kind through errors.Is while keeping the
// original driver error reachable through errors.Is and errors.As.
type classifiedError struct {
	kind  error
	cause error
}

func (e *classifiedError) Error() string { return e.kind.Error() + ": " + e.cause.Error() }

func (e *classifiedError) Unwrap() []error { return []error{e.kind, e.cause} }

// ClassifyDBError wraps err with one of the typed database failures when its
// SQLSTATE or shape says which one it is, and returns err unchanged otherwise.
// A nil error stays nil and an error that is already typed is not wrapped again.
func ClassifyDBError(err error) error {
	if err == nil {
		return nil
	}
	for _, kind := range []error{ErrDBUnavailable, ErrPoolTimeout, ErrStatementTimeout, ErrLockTimeout, ErrIdleInTransactionTimeout, ErrTooManyBindParameters} {
		if errors.Is(err, kind) {
			return err
		}
	}
	if kind := dbErrorKind(err); kind != nil {
		return &classifiedError{kind: kind, cause: err}
	}
	return err
}

func dbErrorKind(err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch {
		case pgErr.Code == "57014" && strings.Contains(pgErr.Message, "statement timeout"):
			return ErrStatementTimeout
		case pgErr.Code == pgLockNotAvailable:
			return ErrLockTimeout
		case pgErr.Code == "25P03":
			return ErrIdleInTransactionTimeout
		case pgErr.Code == "57P01", pgErr.Code == "57P02", pgErr.Code == "57P03", pgErr.Code == "53300":
			return ErrDBUnavailable
		case strings.HasPrefix(pgErr.Code, "08"):
			return ErrDBUnavailable
		default:
			return nil
		}
	}
	var connErr *pgconn.ConnectError
	var netErr net.Error
	switch {
	case strings.Contains(err.Error(), "extended protocol limited to"):
		return ErrTooManyBindParameters
	case errors.As(err, &connErr),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, net.ErrClosed),
		errors.As(err, &netErr) && !netErr.Timeout(),
		strings.Contains(err.Error(), "conn closed"),
		strings.Contains(err.Error(), "conn dead"):
		return ErrDBUnavailable
	}
	return nil
}

// classifyBeginError types a failure to start a transaction. A deadline or
// cancellation while waiting for a connection means the pool had none free.
func classifyBeginError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &classifiedError{kind: ErrPoolTimeout, cause: err}
	}
	return ClassifyDBError(err)
}

// noTxSupportError is the error a store method returns when the handle cannot begin a transaction.
func noTxSupportError(op string) error {
	return fmt.Errorf("%s: %w", op, ErrTransactionUnsupported)
}
