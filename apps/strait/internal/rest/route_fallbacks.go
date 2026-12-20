package rest

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
)

// notFoundHandler answers a request that matches no route with the JSON error envelope, so a
// client never sees the router's plain-text default body.
func notFoundHandler(w http.ResponseWriter, r *http.Request) {
	respondError(w, r, http.StatusNotFound, APIError{Code: ErrorCodeNotFound, Message: "route not found"})
}

// routableMethods are the methods probed to build the Allow header of a 405 response.
var routableMethods = []string{
	http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
	http.MethodPatch, http.MethodDelete, http.MethodOptions,
}

// methodNotAllowedHandler answers a request whose path exists under other methods with a 405
// in the JSON error envelope. chi hands a custom handler no list of the allowed methods, so the
// handler asks the router which methods match the path and sets the Allow header from that. Below the instance prefix
// it answers as if the path did not exist, because nothing has checked the internal secret yet.
func methodNotAllowedHandler(routes chi.Routes) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, instancePrefix+"/") {
			notFoundHandler(w, r)
			return
		}
		var allowed []string
		for _, method := range routableMethods {
			if method == r.Method {
				continue
			}
			if routes.Match(chi.NewRouteContext(), method, r.URL.Path) {
				allowed = append(allowed, method)
			}
		}
		slices.Sort(allowed)
		for _, method := range allowed {
			w.Header().Add("Allow", method)
		}
		respondError(w, r, http.StatusMethodNotAllowed, APIError{
			Code:    ErrorCodeMethodNotAllowed,
			Message: "method not allowed for this route",
		})
	}
}

// requestTimeoutMiddleware ends a request that runs past timeout. The request context carries
// the deadline, so a module call that honors its context is interrupted at the same moment. When
// the deadline has passed before the handler wrote anything, the client gets a 504 in the JSON
// error envelope, replacing whatever the interrupted handler tried to write on its way out.
func requestTimeoutMiddleware(timeout time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r = r.WithContext(ctx)

			tw := &timeoutResponseWriter{ResponseWriter: w, r: r}
			next.ServeHTTP(tw, r)
			if !tw.wrote && ctx.Err() == context.DeadlineExceeded {
				tw.writeTimeout()
			}
		})
	}
}

// timeoutResponseWriter turns the first write after the deadline into the 504 envelope and
// discards the rest of that response. A response already under way is passed through untouched.
type timeoutResponseWriter struct {
	http.ResponseWriter

	r        *http.Request
	wrote    bool
	timedOut bool
}

func (t *timeoutResponseWriter) WriteHeader(status int) {
	if t.wrote {
		return
	}
	if t.r.Context().Err() == context.DeadlineExceeded {
		t.writeTimeout()
		return
	}
	t.wrote = true
	t.ResponseWriter.WriteHeader(status)
}

func (t *timeoutResponseWriter) Write(p []byte) (int, error) {
	if !t.wrote {
		t.WriteHeader(http.StatusOK)
	}
	if t.timedOut {
		return len(p), nil
	}
	return t.ResponseWriter.Write(p)
}

func (t *timeoutResponseWriter) Flush() {
	if f, ok := t.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (t *timeoutResponseWriter) Unwrap() http.ResponseWriter {
	return t.ResponseWriter
}

func (t *timeoutResponseWriter) writeTimeout() {
	t.wrote = true
	t.timedOut = true
	h := t.ResponseWriter.Header()
	h.Del("Content-Length")
	h.Del("ETag")
	respondError(t.ResponseWriter, t.r, http.StatusGatewayTimeout, APIError{
		Code:    ErrorCodeGatewayTimeout,
		Message: "request timed out",
	})
}
