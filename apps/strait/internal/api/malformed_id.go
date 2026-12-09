package api

import (
	"net/http"
	"slices"

	"github.com/go-chi/chi/v5"

	"strait/internal/store"
)

const malformedIDMessage = "invalid id: ids are UUIDs"

// malformedIDMiddleware turns a server error into a 400 when the database
// refused an id of the request for not being a UUID. Ids arrive in paths,
// queries, headers and bodies, so the check sits where they all end up rather
// than on each input.
func (s *Server) malformedIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, ids := store.ContextWithMalformedIDs(r.Context())
		r = r.WithContext(ctx)
		next.ServeHTTP(&malformedIDWriter{ResponseWriter: w, request: r, ids: ids}, r)
	})
}

type malformedIDWriter struct {
	http.ResponseWriter
	request     *http.Request
	ids         *store.MalformedIDs
	wroteHeader bool
	replaced    bool
}

func (w *malformedIDWriter) WriteHeader(status int) {
	if status < http.StatusOK {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	if status < http.StatusInternalServerError || !w.ids.Seen() {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	w.replaced = true
	w.Header().Del("Content-Length")
	respondError(w.ResponseWriter, w.request, http.StatusBadRequest, malformedIDMessage)
}

func (w *malformedIDWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.replaced {
		// The handler's error body is dropped in favor of the one already sent.
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

// Flush keeps streaming handlers working through the wrapper.
func (w *malformedIDWriter) Flush() {
	flusher, ok := w.ResponseWriter.(http.Flusher)
	if !ok {
		return
	}
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	flusher.Flush()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *malformedIDWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// refusedPathID reports whether the database refused only ids that came from the request path. The
// resource such a path names cannot exist, so a handler answers 404 for it as for an id that is
// well formed and absent. An id from the query or the body, and a refusal that names no value, are
// left to malformedIDMiddleware.
func refusedPathID(r *http.Request) bool {
	ids := store.MalformedIDsFromContext(r.Context())
	if ids == nil || !ids.Seen() {
		return false
	}
	values, complete := ids.Refused()
	route := chi.RouteContext(r.Context())
	if !complete || len(values) == 0 || route == nil {
		return false
	}
	return !slices.ContainsFunc(values, func(value string) bool {
		return !slices.Contains(route.URLParams.Values, value)
	})
}
