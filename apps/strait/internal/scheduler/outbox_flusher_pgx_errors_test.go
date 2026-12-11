package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net"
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

// TestClassifyOutboxEnqueueError_PgxClassification pins how the classifier
// reads real pgx errors. Anything it does not recognize is retryable; only a
// data exception or integrity violation (SQLSTATE class 22 or 23) is terminal,
// unless the error also reports SafeToRetry, which is checked first.
func TestClassifyOutboxEnqueueError_PgxClassification(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name string
		err  error
		want outboxEnqueueDisposition
	}{
		{name: "nil", err: nil, want: outboxEnqueueRetryable},
		{name: "serialization failure", err: &pgconn.PgError{Code: "40001"}, want: outboxEnqueueRetryable},
		{name: "deadlock", err: &pgconn.PgError{Code: "40P01"}, want: outboxEnqueueRetryable},
		{name: "deadlock wrapped", err: fmt.Errorf("enqueue: %w", &pgconn.PgError{Code: "40P01"}), want: outboxEnqueueRetryable},
		{name: "connection exception class", err: &pgconn.PgError{Code: "08006"}, want: outboxEnqueueRetryable},
		{name: "unique violation", err: &pgconn.PgError{Code: "23505"}, want: outboxEnqueueTerminal},
		{name: "invalid text representation", err: &pgconn.PgError{Code: "22P02"}, want: outboxEnqueueTerminal},
		{name: "connect refused", err: refusedConnectError(context.Background(), t), want: outboxEnqueueRetryable},
		{name: "connect with a canceled context", err: refusedConnectError(canceled, t), want: outboxEnqueueRetryable},
		{name: "plain context cancel", err: context.Canceled, want: outboxEnqueueRetryable},
		{name: "plain deadline exceeded", err: context.DeadlineExceeded, want: outboxEnqueueRetryable},
		{name: "SafeToRetry error", err: safeRetryError{}, want: outboxEnqueueRetryable},
		{name: "SafeToRetry error wrapped", err: fmt.Errorf("begin: %w", safeRetryError{}), want: outboxEnqueueRetryable},
		{name: "SafeToRetry beats a terminal code", err: safeRetryPgError{&pgconn.PgError{Code: "23505"}}, want: outboxEnqueueRetryable},
		{name: "unclassified error", err: errors.New("boom"), want: outboxEnqueueRetryable},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, classifyOutboxEnqueueError(tc.err))
		})
	}
}
