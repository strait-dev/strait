package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

var (
	// ErrUnavailable reports a read that ClickHouse did not answer: there is no client, the server is down, or it takes no
	// more work. The same read can succeed later.
	ErrUnavailable = errors.New("clickhouse is not available")
	// ErrQueryTimeout reports a read that ClickHouse did not finish within its time limit.
	ErrQueryTimeout = errors.New("clickhouse did not answer in time")
)

// readTimeout bounds one analytics read, so a request never hangs on a slow or silent server.
const readTimeout = 10 * time.Second

// unavailableCodes are the server errors that say it cannot take the query now, whatever the query is.
var unavailableCodes = map[int32]bool{
	202: true, // TOO_MANY_SIMULTANEOUS_QUERIES
	203: true, // NO_FREE_CONNECTION
	242: true, // TABLE_IS_READ_ONLY
	279: true, // ALL_CONNECTION_TRIES_FAILED
	516: true, // AUTHENTICATION_FAILED
	999: true, // KEEPER_EXCEPTION
}

// timeoutCodes are the server errors of a query that ran out of time.
var timeoutCodes = map[int32]bool{
	159: true, // TIMEOUT_EXCEEDED
	160: true, // TOO_SLOW
}

// answerRows are the rows of one read. They hold the time limit of the read until they are closed, and their errors are
// typed as readError types them.
type answerRows struct {
	*sql.Rows

	cancel context.CancelFunc
}

func (r *answerRows) Scan(dest ...any) error { return readError(r.Rows.Scan(dest...)) }

func (r *answerRows) Err() error { return readError(r.Rows.Err()) }

func (r *answerRows) Close() error {
	defer r.cancel()
	return r.Rows.Close()
}

// answerRow is the single row of one read. Scan ends the read.
type answerRow struct {
	row    *sql.Row
	cancel context.CancelFunc
}

func (r *answerRow) Scan(dest ...any) error {
	defer r.cancel()
	return readError(r.row.Scan(dest...))
}

// limited returns ctx with the time limit of one request. A request that reads more than once takes it first, so its
// reads share the limit.
func (s *AnalyticsStore) limited(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.timeout)
}

// begin readies a read: it bounds it, and makes the tables when the server first answers after this process started, so
// a process that started while ClickHouse was down needs no restart.
func (s *AnalyticsStore) begin(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if s.client == nil || s.client.db == nil {
		return nil, nil, fmt.Errorf("%w: there is no client", ErrUnavailable)
	}
	ctx, cancel := s.limited(ctx)
	if err := s.client.EnsureSchema(ctx); err != nil {
		cancel()
		return nil, nil, readError(err)
	}
	// The server gives up on its own too: over HTTP a closed connection does not stop a query.
	seconds := int(s.timeout.Seconds()) + 1
	return clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"max_execution_time": seconds})), cancel, nil
}

// query runs a read that returns rows, which the caller closes.
func (s *AnalyticsStore) query(ctx context.Context, query string, args ...any) (*answerRows, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.client.Query(ctx, query, args...) //nolint:rowserrcheck // the caller reads and closes them
	if err != nil {
		cancel()
		return nil, readError(err)
	}
	return &answerRows{Rows: rows, cancel: cancel}, nil
}

// queryRow runs a read that returns one row, which the caller scans.
func (s *AnalyticsStore) queryRow(ctx context.Context, query string, args ...any) (*answerRow, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	row, err := s.client.QueryRow(ctx, query, args...)
	if err != nil {
		cancel()
		return nil, readError(err)
	}
	return &answerRow{row: row, cancel: cancel}, nil
}

// readError types the reasons a read has no answer. A caller that went away, and a server that refused the query itself,
// keep their own error.
func readError(err error) error {
	if err == nil || isAny(err, context.Canceled, ErrUnavailable, ErrQueryTimeout) {
		return err
	}
	if exception, ok := errors.AsType[*clickhouse.Exception](err); ok {
		switch {
		case timeoutCodes[exception.Code]:
			return fmt.Errorf("%w: %w", ErrQueryTimeout, err)
		case unavailableCodes[exception.Code]:
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		default:
			return err
		}
	}
	network, isNetwork := errors.AsType[net.Error](err)
	switch {
	case isAny(err, context.DeadlineExceeded, clickhouse.ErrAcquireConnTimeout), isNetwork && network.Timeout():
		return fmt.Errorf("%w: %w", ErrQueryTimeout, err)
	case isNetwork, isAny(err, io.EOF, io.ErrUnexpectedEOF, driver.ErrBadConn, sql.ErrConnDone, net.ErrClosed):
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	default:
		return err
	}
}

func isAny(err error, targets ...error) bool {
	return slices.ContainsFunc(targets, func(target error) bool { return errors.Is(err, target) })
}

// wholeDays returns the UTC days that lie wholly in the window [from, to), as the first one and the one after the last.
// The daily tables answer for them, and the raw rows for the parts of days at the edges. With no whole day the two are
// equal.
func wholeDays(from, to time.Time) (first, end time.Time) {
	const day = 24 * time.Hour
	first = from.UTC().Truncate(day)
	if first.Before(from) {
		first = first.Add(day)
	}
	end = to.UTC().Truncate(day)
	if end.Before(first) {
		end = first
	}
	return first, end
}

// dailyArgs are the arguments of one read of a daily table: the project and the whole days of the window.
func dailyArgs(projectID string, from, to time.Time) []any {
	first, end := wholeDays(from, to)
	return []any{projectID, first.Format(time.DateOnly), end.Format(time.DateOnly)}
}

// edgeArgs are the arguments of the raw read that goes with dailyArgs: the window without its whole days.
func edgeArgs(projectID string, from, to time.Time) []any {
	first, end := wholeDays(from, to)
	return []any{projectID, from, to, first, end}
}
