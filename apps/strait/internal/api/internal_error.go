package api

import (
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	chimw "github.com/go-chi/chi/v5/middleware"

	"strait/internal/store"
)

// internalServerError is a 500 that keeps what failed. The response writer
// answers it with the client error of its own cause when the database refused a
// value the caller sent, and logs the cause otherwise. Its message is the
// public one: the cause is never part of it.
type internalServerError struct {
	huma.StatusError
	cause error
}

// internalError is the 500 a handler returns over a failed call. Every 500 with
// an error in hand is built with it, so no cause is lost on the way to the
// response.
func internalError(msg string, cause error) error {
	return &internalServerError{StatusError: huma.Error500InternalServerError(msg), cause: cause}
}

func (e *internalServerError) Unwrap() error { return e.cause }

// respondServerError answers a request that failed with cause: with the client
// error cause stands for, or with a 500 that says public. context names the
// operation in the log.
func respondServerError(w http.ResponseWriter, r *http.Request, public, context string, cause error) {
	status, message, refused := store.RefusalOf(cause)
	if !refused {
		status, message = http.StatusInternalServerError, public
		var path, projectID string
		if r != nil {
			path, projectID = r.URL.Path, projectIDFromContext(r.Context())
		}
		slog.Error("request failed", "status", status, "message", context,
			"path", path, "project_id", projectID, "request_id", requestIDOf(r), "error", cause)
	}
	respondJSON(w, status, ErrorResponse{Error: normalizeAPIError(status, message), RequestID: requestIDOf(r)})
}

// requestIDOf returns the request id of r, or "" when it has none.
func requestIDOf(r *http.Request) string {
	if r == nil {
		return ""
	}
	return chimw.GetReqID(r.Context())
}
