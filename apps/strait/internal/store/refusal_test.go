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

// Only a value the caller sent is a refusal. Everything else, an empty id
// included, has to stay a server error.
func TestRefusalTracer(t *testing.T) {
	t.Parallel()

	pgErr := func(code, message, detail string) error {
		return fmt.Errorf("write: %w", &pgconn.PgError{Code: code, Message: message, Detail: detail})
	}
	tests := []struct {
		name string
		err  error
		want Refusal
	}{
		{name: "REST-219 refused uuid", err: pgErr("22P02", `invalid input syntax for type uuid: "nope"`, ""), want: RefusalMalformedID},
		{name: "REST-219 empty uuid", err: pgErr("22P02", `invalid input syntax for type uuid: ""`, "")},
		{name: "REST-219 another type", err: pgErr("22P02", `invalid input syntax for type integer: "nope"`, "")},
		{name: "REST-219 uuid array element", err: errors.New("failed to encode args[0]: unable to encode []string{\"nope\"} into binary format for _uuid (OID 2951): cannot parse UUID nope"), want: RefusalMalformedID},
		{name: "REST-219 empty uuid array element", err: errors.New("failed to encode args[0]: unable to encode []string{\"\"} into binary format for _uuid (OID 2951): cannot parse UUID ")},
		{name: "REST-219 NUL byte", err: pgErr("22021", "invalid byte sequence for encoding \"UTF8\": 0x00", ""), want: RefusalMalformedText},
		{name: "REST-219 unique violation", err: pgErr("23505", `duplicate key value violates unique constraint "jobs_project_id_slug_key"`, ""), want: RefusalDuplicate},
		{
			name: "REST-219 foreign key to a missing row",
			err: pgErr("23503", `insert or update on table "jobs" violates foreign key constraint "jobs_group_id_fkey"`,
				`Key (group_id)=(0190c7b2-0000-7000-8000-000000000001) is not present in table "job_groups".`),
			want: RefusalMissingReference,
		},
		{
			name: "REST-219 foreign key from a row that still points here",
			err: pgErr("23503", `update or delete on table "environments" violates foreign key constraint "jobs_environment_id_fkey" on table "jobs"`,
				`Key (id)=(0190c7b2-0000-7000-8000-000000000001) is still referenced from table "jobs".`),
			want: RefusalReferenceInUse,
		},
		{name: "REST-219 another error", err: pgErr("23514", "new row violates check constraint", "")},
		{name: "REST-219 no error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, refusals := ContextWithRefusals(context.Background())
			RefusalTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: tt.err})
			assert.Equal(t, tt.want, refusals.Reason())
		})
	}
}

// A violation aborts the transaction, so every later statement of the request
// fails for that reason and names no value of its own: the first refusal is the
// cause the response reports.
func TestRefusalsKeepTheFirst(t *testing.T) {
	t.Parallel()

	refuse := func(ctx context.Context, err error) {
		RefusalTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: err})
	}
	duplicate := &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"}
	malformed := &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "nope"`}

	t.Run("REST-219 the first refusal stays", func(t *testing.T) {
		t.Parallel()
		ctx, refusals := ContextWithRefusals(context.Background())
		refuse(ctx, duplicate)
		refuse(ctx, &pgconn.PgError{Code: "25P02", Message: "current transaction is aborted"})
		refuse(ctx, malformed)

		assert.Equal(t, RefusalDuplicate, refusals.Reason())
	})

	t.Run("REST-219 a tenant id the store refuses is recorded", func(t *testing.T) {
		t.Parallel()
		ctx, refusals := ContextWithRefusals(context.Background())
		require.Error(t, checkScopeID(ctx, "not-a-project"))

		assert.Equal(t, RefusalMalformedID, refusals.Reason())
	})

	t.Run("REST-219 a context with no record is left alone", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, RefusalsFromContext(context.Background()))
		refuse(context.Background(), malformed)
	})
}
