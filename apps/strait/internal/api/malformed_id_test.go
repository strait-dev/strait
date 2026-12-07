package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
)

// A request that failed on a malformed id is the caller's error: 400, not 500.
// Any other response passes through unchanged.
func TestMalformedIDMiddleware(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		refused    bool
		status     int
		wantStatus int
		wantBody   string
	}{
		{name: "server error after a refused id", refused: true, status: http.StatusInternalServerError, wantStatus: http.StatusBadRequest, wantBody: malformedIDMessage},
		{name: "server error", status: http.StatusInternalServerError, wantStatus: http.StatusInternalServerError, wantBody: "handler body"},
		{name: "not found after a refused id", refused: true, status: http.StatusNotFound, wantStatus: http.StatusNotFound, wantBody: "handler body"},
		{name: "success", status: http.StatusOK, wantStatus: http.StatusOK, wantBody: "handler body"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			handler := (&Server{}).malformedIDMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.refused {
					store.MalformedIDTracer{}.TraceQueryEnd(r.Context(), nil, pgx.TraceQueryEndData{
						Err: &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "nope"`},
					})
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte("handler body"))
			}))

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/jobs/nope", nil))

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantBody)
			if tt.wantBody == malformedIDMessage {
				assert.NotContains(t, rec.Body.String(), "handler body")
			}
		})
	}
}
