package store

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// The caller answers 404 only when every refusal names a value of its path, so the record keeps
// what the server named and says when a refusal could not name one.
func TestMalformedIDsRefused(t *testing.T) {
	t.Parallel()

	refuse := func(ctx context.Context, err error) {
		MalformedIDTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: err})
	}
	named := func(value string) error {
		return fmt.Errorf("get job: %w", &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "` + value + `"`})
	}
	arrayElement := errors.New("failed to encode args[0]: unable to encode []string{\"nope\"} into binary format for _uuid (OID 2951): cannot parse UUID nope")

	t.Run("REST-210 a refusal keeps the value the server named", func(t *testing.T) {
		t.Parallel()
		ctx, ids := ContextWithMalformedIDs(context.Background())
		refuse(ctx, named("not-a-real-schedule"))
		refuse(ctx, named("another"))

		values, complete := ids.Refused()
		assert.Equal(t, []string{"not-a-real-schedule", "another"}, values)
		assert.True(t, complete)
	})

	t.Run("REST-210 an array element names no value", func(t *testing.T) {
		t.Parallel()
		ctx, ids := ContextWithMalformedIDs(context.Background())
		refuse(ctx, named("first"))
		refuse(ctx, arrayElement)

		values, complete := ids.Refused()
		assert.Equal(t, []string{"first"}, values)
		assert.False(t, complete)
		assert.True(t, ids.Seen())
	})

	t.Run("REST-210 a tenant id the store refuses is recorded with its value", func(t *testing.T) {
		t.Parallel()
		ctx, ids := ContextWithMalformedIDs(context.Background())
		require.Error(t, checkScopeID(ctx, "not-a-project"))

		values, complete := ids.Refused()
		assert.Equal(t, []string{"not-a-project"}, values)
		assert.True(t, complete)
	})

	t.Run("REST-210 a context with no record is left alone", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, MalformedIDsFromContext(context.Background()))
		refuse(context.Background(), named("nope"))
	})
}
