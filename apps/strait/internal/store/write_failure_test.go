package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// safeRetryError is an error that reports SafeToRetry, as pgconn's own
// connection-lock and context-already-done errors do.
type safeRetryError struct{}

func (safeRetryError) Error() string     { return "failed before any bytes were sent" }
func (safeRetryError) SafeToRetry() bool { return true }

// safeRetryPgError is a server error that also reports SafeToRetry, to pin
// which check wins when both apply.
type safeRetryPgError struct{ *pgconn.PgError }

func (safeRetryPgError) SafeToRetry() bool { return true }

// refusedConnectError dials a closed loopback port through pgconn, so the
// result is the *pgconn.ConnectError the pgx version in go.mod produces.
func refusedConnectError(ctx context.Context, t *testing.T) error {
	t.Helper()
	var listener net.ListenConfig
	ln, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	_, err = pgconn.Connect(ctx, "postgres://u:p@"+addr+"/db?sslmode=disable&connect_timeout=2")
	require.Error(t, err)
	var connectErr *pgconn.ConnectError
	require.ErrorAs(t, err, &connectErr)
	return err
}

// TestRetryableWriteError pins how the classifier reads
// real pgx errors. pgx 5.13 made pgconn.SafeToRetry unwrap with errors.As, so a
// wrapped error that reports SafeToRetry is retryable. A connect error does not
// report it, but nothing was sent, so it is retried too unless the caller gave
// up or the server answered with a reason that will not pass.
func TestRetryableWriteError(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "serialization failure is not retried here", err: &pgconn.PgError{Code: "40001"}, want: false},
		{name: "deadlock", err: &pgconn.PgError{Code: "40P01"}, want: true},
		{name: "deadlock wrapped", err: fmt.Errorf("claim run: %w", &pgconn.PgError{Code: "40P01"}), want: true},
		{name: "connection exception class", err: &pgconn.PgError{Code: "08006"}, want: true},
		{name: "unique violation", err: &pgconn.PgError{Code: "23505"}, want: false},
		{name: "DUR-102 disk full", err: &pgconn.PgError{Code: "53100"}, want: true},
		{name: "DUR-074 out of shared memory", err: fmt.Errorf("move runs: %w", &pgconn.PgError{Code: "53200"}), want: true},
		{name: "DUR-072 the server is shutting down", err: &pgconn.PgError{Code: "57P01"}, want: true},
		{name: "DUR-072 the server crashed", err: &pgconn.PgError{Code: "57P02"}, want: true},
		{name: "DUR-072 connect refused", err: fmt.Errorf("move runs: %w", refusedConnectError(context.Background(), t)), want: true},
		{name: "RUNS-470 the server is a standby now", err: &pgconn.PgError{Code: "25006"}, want: true},
		{name: "RUNS-470 the connection ended in the middle of an answer", err: fmt.Errorf("move runs: %w", io.ErrUnexpectedEOF), want: true},
		{name: "RUNS-470 the connection ended before an answer", err: fmt.Errorf("move runs: %w", io.EOF), want: true},
		{name: "RUNS-470 the connection was reset", err: fmt.Errorf("move runs: %w", &net.OpError{Op: "read", Err: syscall.ECONNRESET}), want: true},
		{name: "RUNS-470 the connection was closed here", err: net.ErrClosed, want: true},
		{name: "RUNS-470 pgx closed the connection before", err: errors.New("move runs: conn closed"), want: true},
		{name: "a lost connection of a caller that gave up", err: fmt.Errorf("%w: %w", context.Canceled, io.ErrUnexpectedEOF), want: false},
		{name: "a value jsonb refuses", err: &pgconn.PgError{Code: "22P05"}, want: false},
		{name: "connect with a canceled context", err: refusedConnectError(canceled, t), want: false},
		{name: "plain context cancel", err: context.Canceled, want: false},
		{name: "plain deadline exceeded", err: context.DeadlineExceeded, want: true},
		{name: "SafeToRetry error", err: safeRetryError{}, want: true},
		{name: "SafeToRetry error wrapped", err: fmt.Errorf("begin: %w", safeRetryError{}), want: true},
		{name: "SafeToRetry beats a non-retryable code", err: safeRetryPgError{&pgconn.PgError{Code: "23505"}}, want: true},
		{name: "unclassified error", err: errors.New("boom"), want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, RetryableWriteError(tc.err))
		})
	}
}
