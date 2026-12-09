package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

// requireUUIDPath answers 404 when a named path parameter is not a UUID, before
// the handler or any statement runs. Every id of such a path names a row whose
// key is a uuid column, so text that is no UUID names nothing. The answer is the
// same for every route and every kind of malformed text, a NUL byte included: no
// route answers 400 for one and 404 for another, and no handler sees the value.
// Ids in a query string or a body are checked by request validation and answer
// 400 there.
//
// Mount it on the route that holds the parameter, or on the sub-router the
// parameter opens, so chi has matched the route and filled the parameter in. A
// parameter that is text (an event key, a worker id, a step reference) is not
// named here and takes any text.
//
// Ids are uuid keys because the database makes them so. A server built without a
// database pool (a unit test over a mock store) has no such key to protect and
// takes the ids its store takes; the check applies wherever a pool is wired.
func (s *Server) requireUUIDPath(names ...string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s.txPool != nil {
				for _, name := range names {
					if !isCanonicalUUID(chi.URLParam(r, name)) {
						respondError(w, r, http.StatusNotFound, APIError{Code: ErrorCodeNotFound, Message: "not found"})
						return
					}
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}

// isCanonicalUUID reports whether s is a UUID in the hyphenated form the API
// returns: 36 characters, hex digits and four hyphens, either case.
func isCanonicalUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	_, err := uuid.Parse(s)
	return err == nil
}
