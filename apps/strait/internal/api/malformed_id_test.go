package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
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

// A typed handler whose statement failed on an id of the request path answers 404, because
// the resource the path names cannot exist. A refusal of any other id, and a refusal that
// names no value, keep the handler's answer for malformedIDMiddleware to turn into a 400.
func TestWriteTypedErrorAnswersARefusedPathID(t *testing.T) {
	t.Parallel()

	refused := func(value string) error {
		return &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "` + value + `"`}
	}
	arrayElement := errors.New("unable to encode into binary format for _uuid (OID 2951): cannot parse UUID nope")
	tests := []struct {
		name       string
		refusals   []error
		handlerErr error
		wantStatus int
	}{
		{name: "REST-210 the path id was refused", refusals: []error{refused("nope")}, handlerErr: huma.Error500InternalServerError("failed to get job"), wantStatus: http.StatusNotFound},
		{name: "REST-210 an id of the body was refused", refusals: []error{refused("from-the-body")}, handlerErr: huma.Error500InternalServerError("failed to get job"), wantStatus: http.StatusInternalServerError},
		{name: "REST-210 the path id and another were refused", refusals: []error{refused("nope"), refused("other")}, handlerErr: huma.Error500InternalServerError("failed to get job"), wantStatus: http.StatusInternalServerError},
		{name: "REST-210 a refusal that names no value", refusals: []error{arrayElement}, handlerErr: huma.Error500InternalServerError("failed to get job"), wantStatus: http.StatusInternalServerError},
		{name: "REST-210 an error that is no status error", refusals: []error{refused("nope")}, handlerErr: errors.New("boom"), wantStatus: http.StatusNotFound},
		{name: "REST-210 a client error is kept", refusals: []error{refused("nope")}, handlerErr: huma.Error409Conflict("conflict"), wantStatus: http.StatusConflict},
		{name: "REST-210 no refusal", handlerErr: huma.Error500InternalServerError("failed to get job"), wantStatus: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			route := chi.NewRouteContext()
			route.URLParams.Add("jobID", "nope")
			ctx, _ := store.ContextWithMalformedIDs(context.WithValue(context.Background(), chi.RouteCtxKey, route))
			for _, err := range tt.refusals {
				store.MalformedIDTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: err})
			}

			rec := httptest.NewRecorder()
			writeTypedError(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/jobs/nope", nil), tt.handlerErr)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.NotContains(t, rec.Body.String(), "failed to get")
		})
	}
}
