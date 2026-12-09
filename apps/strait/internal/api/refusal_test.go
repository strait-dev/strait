package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// refusedRequest returns a request whose pool reported err, as the pool's tracer does in a
// deployment. A nil err reports nothing.
func refusedRequest(t *testing.T, err error) *http.Request {
	t.Helper()
	ctx, _ := store.ContextWithRefusals(context.Background())
	if err != nil {
		store.RefusalTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: err})
	}
	return httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/anything", nil)
}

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

// A handler that only saw a failed statement answers 500. The database knows the caller sent
// something it cannot take, and the request answers that instead, whichever way the handler wrote
// its 500, and without naming a constraint, a table or a statement.
func TestARefusedRequestAnswersAClientErrorInPlaceOfA500(t *testing.T) {
	t.Parallel()

	writers := map[string]func(w http.ResponseWriter, r *http.Request){
		"respondError": func(w http.ResponseWriter, r *http.Request) {
			respondError(w, r, http.StatusInternalServerError, "failed to create job")
		},
		"huma 500 in a typed handler": func(w http.ResponseWriter, r *http.Request) {
			writeTypedError(w, r, huma.Error500InternalServerError("failed to create job"))
		},
		"plain error in a typed handler": func(w http.ResponseWriter, r *http.Request) {
			writeTypedError(w, r, errors.New("insert: boom"))
		},
	}
	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantCode    string
		wantMessage string
	}{
		{"duplicate", errUniqueViolation, http.StatusConflict, ErrorCodeConflict, duplicateMessage},
		{"missing reference", errMissingReference, http.StatusBadRequest, ErrorCodeBadRequest, missingReferenceMessage},
		{"reference in use", errReferenceInUse, http.StatusConflict, ErrorCodeConflict, referenceInUseMessage},
		{"malformed id", errMalformedID, http.StatusBadRequest, ErrorCodeBadRequest, malformedIDMessage},
		{"malformed text", errMalformedText, http.StatusBadRequest, ErrorCodeBadRequest, malformedTextMessage},
	}
	for writerName, write := range writers {
		for _, tt := range tests {
			t.Run("REST-220 "+tt.name+" through "+writerName, func(t *testing.T) {
				t.Parallel()
				rec := httptest.NewRecorder()
				write(rec, refusedRequest(t, tt.err))

				assert.Equal(t, tt.wantStatus, rec.Code)
				answer := decodeAPIError(t, rec)
				assert.Equal(t, tt.wantCode, answer.Code)
				assert.Equal(t, tt.wantMessage, answer.Message)
				for _, leak := range []string{"jobs", "job_groups", "_key", "_fkey", "constraint", "SQLSTATE", "Key ("} {
					assert.NotContains(t, rec.Body.String(), leak)
				}
			})
		}
	}
}

// Only a 500 is the caller's mistake in disguise. A client error the handler chose, a 503 that
// asks for a retry, and a request the database refused nothing of keep their answer.
func TestARefusalLeavesOtherAnswersAlone(t *testing.T) {
	t.Parallel()

	t.Run("REST-220 a handler 4xx keeps its status", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		writeTypedError(rec, refusedRequest(t, errUniqueViolation), huma.Error404NotFound("job not found"))

		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Equal(t, "job not found", decodeAPIError(t, rec).Message)
	})

	t.Run("REST-220 a 503 keeps its status", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		respondError(rec, refusedRequest(t, errUniqueViolation), http.StatusServiceUnavailable, "queue unavailable")

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	})

	t.Run("REST-220 no refusal keeps the 500", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		respondError(rec, refusedRequest(t, errors.New("connection reset")), http.StatusInternalServerError, "failed to create job")

		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Equal(t, "failed to create job", decodeAPIError(t, rec).Message)
	})

	t.Run("REST-220 a request with no record keeps the 500", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		respondError(rec, httptest.NewRequest(http.MethodGet, "/", nil), http.StatusInternalServerError, "failed to get job")

		assert.Equal(t, http.StatusInternalServerError, rec.Code)
	})

	t.Run("REST-220 the middleware gives each request its own record", func(t *testing.T) {
		t.Parallel()
		var seen []*store.Refusals
		handler := (&Server{}).refusalMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			seen = append(seen, store.RefusalsFromContext(r.Context()))
		}))
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

		require.Len(t, seen, 2)
		require.NotNil(t, seen[0])
		require.NotNil(t, seen[1])
		assert.NotSame(t, seen[0], seen[1])
	})
}
