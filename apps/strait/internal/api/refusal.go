package api

import (
	"net/http"

	chimw "github.com/go-chi/chi/v5/middleware"

	"strait/internal/store"
)

// A handler that hits a constraint answers 500 when it has nothing to say about
// the failure, because it sees only that a statement failed. The database knows
// better: it refused a value the caller sent. The pool's RefusalTracer records
// that on the request, and respondError and writeTypedError, which every error
// body goes through, answer the client error in place of the 500. This is the
// one place that maps SQLSTATE classes to a status: a handler never maps a
// constraint by hand, and a store call needs a sentinel error only where the
// message names the conflict ("a job with this slug already exists").
//
// The request transaction rolls back on every 4xx, so the refused request
// writes nothing.
const (
	malformedIDMessage      = "invalid id: ids are UUIDs"
	malformedTextMessage    = "invalid request: a value contains characters that cannot be stored"
	duplicateMessage        = "a resource with the same unique value already exists"
	missingReferenceMessage = "a referenced resource does not exist"
	referenceInUseMessage   = "the resource is still referenced by other resources"
)

// refusalMiddleware gives each request a record for the database to report a
// refusal to.
func (s *Server) refusalMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, _ := store.ContextWithRefusals(r.Context())
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// refusalAnswer returns the client error for the first refusal of the request,
// and false when the database refused nothing.
func refusalAnswer(r *http.Request) (status int, apiError APIError, ok bool) {
	if r == nil {
		return 0, APIError{}, false
	}
	refusals := store.RefusalsFromContext(r.Context())
	if refusals == nil {
		return 0, APIError{}, false
	}
	switch refusals.Reason() {
	case store.RefusalMalformedID:
		return http.StatusBadRequest, APIError{Code: ErrorCodeBadRequest, Message: malformedIDMessage}, true
	case store.RefusalMalformedText:
		return http.StatusBadRequest, APIError{Code: ErrorCodeBadRequest, Message: malformedTextMessage}, true
	case store.RefusalDuplicate:
		return http.StatusConflict, APIError{Code: ErrorCodeConflict, Message: duplicateMessage}, true
	case store.RefusalMissingReference:
		return http.StatusBadRequest, APIError{Code: ErrorCodeBadRequest, Message: missingReferenceMessage}, true
	case store.RefusalReferenceInUse:
		return http.StatusConflict, APIError{Code: ErrorCodeConflict, Message: referenceInUseMessage}, true
	default:
		return 0, APIError{}, false
	}
}

// respondRefusal answers the request with the client error of its refusal in
// place of a 500, and reports whether it did.
func respondRefusal(w http.ResponseWriter, r *http.Request) bool {
	status, apiError, ok := refusalAnswer(r)
	if !ok {
		return false
	}
	respondJSON(w, status, ErrorResponse{Error: normalizeAPIError(status, apiError), RequestID: requestIDOf(r)})
	return true
}

// requestIDOf returns the request id of r, or "" when it has none.
func requestIDOf(r *http.Request) string {
	if r == nil {
		return ""
	}
	return chimw.GetReqID(r.Context())
}
