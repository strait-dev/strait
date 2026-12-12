package store

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Only a value the caller sent is a refusal. Everything else, an empty id
// included, has to stay a server error.
func TestRefusalOf(t *testing.T) {
	t.Parallel()

	pgErr := func(code, message, detail string) error {
		return fmt.Errorf("write: %w", &pgconn.PgError{Code: code, Message: message, Detail: detail})
	}
	duplicate := pgErr("23505", `duplicate key value violates unique constraint "jobs_project_id_slug_key"`, "")
	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantMessage string
	}{
		{name: "REST-219 refused uuid", err: pgErr("22P02", `invalid input syntax for type uuid: "nope"`, ""), wantStatus: http.StatusBadRequest, wantMessage: refusedMalformedID},
		{name: "REST-219 empty uuid", err: pgErr("22P02", `invalid input syntax for type uuid: ""`, "")},
		{name: "REST-219 another type", err: pgErr("22P02", `invalid input syntax for type integer: "nope"`, "")},
		{name: "REST-219 uuid array element", err: errors.New("failed to encode args[0]: unable to encode []string{\"nope\"} into binary format for _uuid (OID 2951): cannot parse UUID nope"), wantStatus: http.StatusBadRequest, wantMessage: refusedMalformedID},
		{name: "REST-219 empty uuid array element", err: errors.New("failed to encode args[0]: unable to encode []string{\"\"} into binary format for _uuid (OID 2951): cannot parse UUID ")},
		{name: "REST-219 an id the store refuses", err: fmt.Errorf("scope: %w", &domain.InvalidIDError{Reason: domain.IDBadCharacter}), wantStatus: http.StatusBadRequest, wantMessage: refusedMalformedID},
		{name: "REST-250 NUL escape in JSON", err: pgErr("22P05", "unsupported Unicode escape sequence", ""), wantStatus: http.StatusBadRequest, wantMessage: refusedMalformedText},
		{name: "REST-219 NUL byte", err: pgErr("22021", "invalid byte sequence for encoding \"UTF8\": 0x00", ""), wantStatus: http.StatusBadRequest, wantMessage: refusedMalformedText},
		{name: "REST-219 unique violation", err: duplicate, wantStatus: http.StatusConflict, wantMessage: refusedDuplicate},
		{name: "REST-219 unique violation behind a sentinel", err: fmt.Errorf("create: %w", refusedAs(ErrJobSlugConflict, duplicate)), wantStatus: http.StatusConflict, wantMessage: refusedDuplicate},
		{
			name: "REST-219 foreign key to a missing row",
			err: pgErr("23503", `insert or update on table "jobs" violates foreign key constraint "jobs_group_id_fkey"`,
				`Key (group_id)=(0190c7b2-0000-7000-8000-000000000001) is not present in table "job_groups".`),
			wantStatus: http.StatusBadRequest, wantMessage: refusedMissingReference,
		},
		{
			name: "REST-219 foreign key from a row that still points here",
			err: pgErr("23503", `update or delete on table "environments" violates foreign key constraint "jobs_environment_id_fkey" on table "jobs"`,
				`Key (id)=(0190c7b2-0000-7000-8000-000000000001) is still referenced from table "jobs".`),
			wantStatus: http.StatusConflict, wantMessage: refusedReferenceInUse,
		},
		{name: "REST-285 a number out of range", err: pgErr("22003", "value overflows numeric format", ""), wantStatus: http.StatusBadRequest, wantMessage: refusedUnstorableValue},
		{name: "REST-285 JSON jsonb cannot read", err: pgErr("22P02", "invalid input syntax for type json", "Unicode low surrogate must follow a high surrogate."), wantStatus: http.StatusBadRequest, wantMessage: refusedUnstorableValue},
		{name: "REST-285 another data exception", err: pgErr("22008", "date/time field value out of range", ""), wantStatus: http.StatusBadRequest, wantMessage: refusedUnstorableValue},
		{name: "REST-285 a division by zero is the server's", err: pgErr("22012", "division by zero", "")},
		{name: "REST-219 another violation", err: pgErr("23514", "new row violates check constraint", "")},
		{name: "REST-219 another error", err: errors.New("connection reset")},
		{name: "REST-219 no error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			status, message, ok := RefusalOf(tt.err)
			assert.Equal(t, tt.wantStatus != 0, ok)
			assert.Equal(t, tt.wantStatus, status)
			assert.Equal(t, tt.wantMessage, message)
		})
	}
}

// A sentinel reads as itself: the statement error behind it is in the chain and
// not in the message.
func TestRefusedSentinelKeepsItsMessage(t *testing.T) {
	t.Parallel()

	cause := &pgconn.PgError{Code: "23505", Message: `duplicate key value violates unique constraint "jobs_project_id_slug_key"`}
	err := refusedAs(ErrJobSlugConflict, cause)

	t.Run("REST-219 a sentinel keeps its message and both errors", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, ErrJobSlugConflict.Error(), err.Error())
		require.ErrorIs(t, err, ErrJobSlugConflict)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Same(t, cause, pgErr)
	})
}
