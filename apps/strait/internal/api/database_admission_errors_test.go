package api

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
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0") //nolint:contextcheck // the test context is the parent.
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	_, err = pgconn.Connect(ctx, "postgres://u:p@"+addr+"/db?sslmode=disable&connect_timeout=2")
	require.Error(t, err)
	var connectErr *pgconn.ConnectError
	require.ErrorAs(t, err, &connectErr)
	return err
}

// TestIsRetryableDatabaseAdmissionError_PgxClassification pins how the
// classifier reads real pgx errors. pgx 5.13 made pgconn.SafeToRetry unwrap
// with errors.As. A connect error does not report SafeToRetry; it is retryable
// here only because its text says "failed to connect".
func TestIsRetryableDatabaseAdmissionError_PgxClassification(t *testing.T) {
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
		{name: "deadlock wrapped", err: fmt.Errorf("trigger: %w", &pgconn.PgError{Code: "40P01"}), want: true},
		{name: "connection exception class", err: &pgconn.PgError{Code: "08006"}, want: true},
		{name: "unique violation", err: &pgconn.PgError{Code: "23505"}, want: false},
		{name: "connect refused", err: refusedConnectError(context.Background(), t), want: true},
		{name: "connect with a canceled context", err: refusedConnectError(canceled, t), want: true},
		{name: "plain context cancel", err: context.Canceled, want: true},
		{name: "plain deadline exceeded", err: context.DeadlineExceeded, want: true},
		{name: "SafeToRetry error", err: safeRetryError{}, want: true},
		{name: "SafeToRetry error wrapped", err: fmt.Errorf("begin: %w", safeRetryError{}), want: true},
		{name: "SafeToRetry beats a non-retryable code", err: safeRetryPgError{&pgconn.PgError{Code: "23505"}}, want: true},
		{name: "unclassified error", err: errors.New("boom"), want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, isRetryableDatabaseAdmissionError(tc.err))
		})
	}
}
