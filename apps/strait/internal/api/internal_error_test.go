package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

var (
	errUniqueViolation = &pgconn.PgError{
		Code: "23505", Message: `duplicate key value violates unique constraint "jobs_project_id_slug_key"`,
		ConstraintName: "jobs_project_id_slug_key", TableName: "jobs",
		Detail: "Key (project_id, slug)=(0190c7b2-0000-7000-8000-000000000001, dup) already exists.",
	}
	errMissingReference = &pgconn.PgError{
		Code: "23503", Message: `insert or update on table "jobs" violates foreign key constraint "jobs_group_id_fkey"`,
		ConstraintName: "jobs_group_id_fkey", TableName: "jobs",
		Detail: `Key (group_id)=(0190c7b2-0000-7000-8000-000000000001) is not present in table "job_groups".`,
	}
	errReferenceInUse = &pgconn.PgError{
		Code: "23503", Message: `update or delete on table "job_groups" violates foreign key constraint "jobs_group_id_fkey" on table "jobs"`,
		ConstraintName: "jobs_group_id_fkey", TableName: "job_groups",
		Detail: `Key (id)=(0190c7b2-0000-7000-8000-000000000001) is still referenced from table "jobs".`,
	}
	errMalformedID   = &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "nope"`}
	errMalformedText = &pgconn.PgError{Code: "22021", Message: `invalid byte sequence for encoding "UTF8": 0x00`}
)

func decodeAPIError(t *testing.T, rec *httptest.ResponseRecorder) APIError {
	t.Helper()
	var body ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	require.NotNil(t, body.Error, rec.Body.String())
	return *body.Error
}

func anythingRequest() *http.Request {
	return httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/anything", nil)
}

// A handler over a failed statement answers 500. When the database refused a
// value the caller sent, the request answers that instead, whichever way the
// handler wrote its 500, and without naming a constraint, a table or a statement.
func TestA500OverARefusedStatementAnswersAClientError(t *testing.T) {
	t.Parallel()

	writers := map[string]func(w http.ResponseWriter, r *http.Request, cause error){
		"respondServerError": func(w http.ResponseWriter, r *http.Request, cause error) {
			respondServerError(w, r, "failed to create job", cause)
		},
		"a typed handler": func(w http.ResponseWriter, r *http.Request, cause error) {
			writeTypedError(w, r, internalError("failed to create job", fmt.Errorf("create job: %w", cause)))
		},
		"a plain error in a typed handler": func(w http.ResponseWriter, r *http.Request, cause error) {
			writeTypedError(w, r, fmt.Errorf("create job: %w", cause))
		},
	}
	tests := []struct {
		name       string
		cause      error
		wantStatus int
		wantCode   string
	}{
		{"duplicate", errUniqueViolation, http.StatusConflict, ErrorCodeConflict},
		{"missing reference", errMissingReference, http.StatusBadRequest, ErrorCodeBadRequest},
		{"reference in use", errReferenceInUse, http.StatusConflict, ErrorCodeConflict},
		{"malformed id", errMalformedID, http.StatusBadRequest, ErrorCodeBadRequest},
		{"malformed text", errMalformedText, http.StatusBadRequest, ErrorCodeBadRequest},
	}
	for writerName, write := range writers {
		for _, tt := range tests {
			t.Run("REST-220 "+tt.name+" through "+writerName, func(t *testing.T) {
				t.Parallel()
				rec := httptest.NewRecorder()
				write(rec, anythingRequest(), tt.cause)

				assert.Equal(t, tt.wantStatus, rec.Code)
				answer := decodeAPIError(t, rec)
				assert.Equal(t, tt.wantCode, answer.Code)
				_, public, ok := store.RefusalOf(tt.cause)
				require.True(t, ok)
				assert.Equal(t, public, answer.Message)
				for _, leak := range []string{"jobs", "job_groups", "_key", "_fkey", "constraint", "SQLSTATE", "Key ("} {
					assert.NotContains(t, rec.Body.String(), leak)
				}
			})
		}
	}
}

// Only the cause a 500 carries is read. A status the handler chose stands,
// whatever the database refused on the way to it.
func TestARefusalLeavesOtherAnswersAlone(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		err  error
		want int
	}{
		{"a 4xx", fmt.Errorf("%w: %w", huma.Error404NotFound("job not found"), errUniqueViolation), http.StatusNotFound},
		{"a 503", fmt.Errorf("%w: %w", huma.Error503ServiceUnavailable("retry"), errUniqueViolation), http.StatusServiceUnavailable},
		{"a 503 with its own body", &rawStatusError{status: http.StatusServiceUnavailable, body: DispatchEventResponse{}}, http.StatusServiceUnavailable},
		{"a 500 over another failure", internalError("failed to create job", errors.New("connection reset")), http.StatusInternalServerError},
		{"a 500 with no cause", huma.Error500InternalServerError("failed to create job"), http.StatusInternalServerError},
	} {
		t.Run("REST-220 "+tt.name+" keeps its status", func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			writeTypedError(rec, anythingRequest(), tt.err)

			assert.Equal(t, tt.want, rec.Code, rec.Body.String())
		})
	}

	t.Run("REST-220 a 500 from respondServerError keeps its own message", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		respondServerError(rec, anythingRequest(), "failed to get job", errors.New("connection reset"))

		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Equal(t, "failed to get job", decodeAPIError(t, rec).Message)
	})
}

// The log of a server failure names its cause; the response never does.
//
//nolint:paralleltest // swaps the process default logger.
func TestAServerFailureIsLoggedWithItsCause(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for name, write := range map[string]func(w http.ResponseWriter, r *http.Request){
		"respondServerError": func(w http.ResponseWriter, r *http.Request) {
			respondServerError(w, r, "failed to get job", errors.New("reset by respond"))
		},
		"a typed handler": func(w http.ResponseWriter, r *http.Request) {
			writeTypedError(w, r, internalError("failed to get job", errors.New("reset by typed")))
		},
		"a plain error": func(w http.ResponseWriter, r *http.Request) {
			writeTypedError(w, r, errors.New("reset by plain"))
		},
	} {
		t.Run("REST-224 "+name, func(t *testing.T) {
			logged.Reset()
			rec := httptest.NewRecorder()
			write(rec, anythingRequest())

			assert.Equal(t, http.StatusInternalServerError, rec.Code)
			assert.Contains(t, logged.String(), "reset by ")
			assert.NotContains(t, rec.Body.String(), "reset by ")
		})
	}
}
