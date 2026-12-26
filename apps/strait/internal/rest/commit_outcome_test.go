package rest

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A server that ends the session may do so after it stored the commit, so only an error that leaves the session
// open proves that nothing was stored.
func TestCommitOutcomeUnknown_DB174(t *testing.T) {
	t.Parallel()
	_, refused := pgconn.Connect(t.Context(), "postgres://strait@127.0.0.1:1/strait?connect_timeout=5")
	require.Error(t, refused)
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"the server refused the commit", &pgconn.PgError{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "40001"}, false},
		{"the server was shut down", &pgconn.PgError{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "57P01"}, true},
		{"the server crashed", &pgconn.PgError{Severity: "PANIC", SeverityUnlocalized: "PANIC", Code: "XX000"}, true},
		{"a server that names its severities in its own language", &pgconn.PgError{Severity: "FATALE", SeverityUnlocalized: "FATAL", Code: "57P02"}, true},
		{"a pooler that sends no severity but the localized one", &pgconn.PgError{Severity: "FATAL", Code: "57P01"}, true},
		{"the session was refused, so the commit was never sent", refused, false},
		{"the connection broke", errors.New("unexpected EOF"), true},
		{"the caller waited too long", context.DeadlineExceeded, true},
		{"an error of the code", errors.New("no such column"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, commitOutcomeUnknown(fmt.Errorf("commit: %w", tc.err)))
		})
	}
}
