package store

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
)

// Only a refused non-empty value is the caller's mistake. Everything else, an
// empty id included, has to stay a server error.
func TestMalformedIDTracer(t *testing.T) {
	t.Parallel()

	pgErr := func(code, message string) error {
		return fmt.Errorf("get job: %w", &pgconn.PgError{Code: code, Message: message})
	}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "refused value", err: pgErr("22P02", `invalid input syntax for type uuid: "nope"`), want: true},
		{name: "empty value", err: pgErr("22P02", `invalid input syntax for type uuid: ""`)},
		{name: "another type", err: pgErr("22P02", `invalid input syntax for type integer: "nope"`)},
		{name: "another error", err: pgErr("23505", "duplicate key value violates unique constraint")},
		{name: "array element", err: errors.New("failed to encode args[0]: unable to encode []string{\"nope\"} into binary format for _uuid (OID 2951): cannot parse UUID nope"), want: true},
		{name: "empty array element", err: errors.New("failed to encode args[0]: unable to encode []string{\"\"} into binary format for _uuid (OID 2951): cannot parse UUID ")},
		{name: "no error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, ids := ContextWithMalformedIDs(context.Background())
			MalformedIDTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: tt.err})
			assert.Equal(t, tt.want, ids.Seen())
		})
	}
}
