package api

import (
	"net/http"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"strait/internal/store"
)

// Every parameter of a route path is a uuid key unless it is named here, so a
// route added later is checked without being told. These are text: a key, a
// reference, and ids a caller, the sign-in service or a worker chooses.
var textPathParams = []string{"eventKey", "prefix", "key", "stepRef", "orgID", "userID", "workerID", "fromVersionID", "toVersionID"}

// isTextPathParam reports whether the parameter takes any text. A workflow
// version is addressed by text; a job version of the same name is a UUID.
func isTextPathParam(pattern, name string) bool {
	if name == "versionID" && strings.Contains(pattern, "/workflows/") {
		return true
	}
	return slices.Contains(textPathParams, name)
}

// requireUUIDPath answers 404 when an id in the path is not a UUID, before the
// handler or any statement of it runs: text that is no UUID names no row. The
// answer is the same for every route and every kind of malformed text, a NUL
// byte included. Ids in a query string or a body are checked by request
// validation and answer 400 there.
//
// A UUID is what google/uuid accepts: hyphenated or not, braced or as a urn, in
// either case. The handler gets the canonical form, so that what compares ids as
// text (a cache key, a channel name, a policy) sees one spelling of each.
//
// A server built without a database pool (a unit test over a mock store) has no
// uuid key to protect and takes the ids its store takes.
func (s *Server) requireUUIDPath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rctx := chi.RouteContext(r.Context()); s.txPool != nil && rctx != nil {
			pattern := rctx.RoutePattern()
			for i, name := range rctx.URLParams.Keys {
				if name == "*" || isTextPathParam(pattern, name) {
					continue
				}
				value := rctx.URLParams.Values[i]
				if uuid.Validate(value) != nil {
					respondError(w, r, http.StatusNotFound, APIError{Code: ErrorCodeNotFound, Message: "not found"})
					return
				}
				rctx.URLParams.Values[i] = uuid.MustParse(value).String()
			}
		}
		next.ServeHTTP(w, r)
	})
}

// idCheckedRouter registers every endpoint behind check, ahead of the
// endpoint's own middlewares, so no permission or rate limit check reads an id
// that was not looked at. Middlewares of a Use run before it, as they run before
// the route is fully matched.
type idCheckedRouter struct {
	chi.Router
	check  func(http.Handler) http.Handler
	inline []func(http.Handler) http.Handler
}

var _ chi.Router = idCheckedRouter{}

func (c idCheckedRouter) endpoint() chi.Router {
	return c.Router.With(append([]func(http.Handler) http.Handler{c.check}, c.inline...)...)
}

func (c idCheckedRouter) With(middlewares ...func(http.Handler) http.Handler) chi.Router {
	c.inline = append(slices.Clone(c.inline), middlewares...)
	return c
}

func (c idCheckedRouter) Group(fn func(chi.Router)) chi.Router {
	return c.Router.Group(func(group chi.Router) {
		fn(idCheckedRouter{Router: group, check: c.check, inline: c.inline})
	})
}

func (c idCheckedRouter) Route(pattern string, fn func(chi.Router)) chi.Router {
	parent := c.Router
	if len(c.inline) > 0 {
		parent = parent.With(c.inline...)
	}
	return parent.Route(pattern, func(sub chi.Router) {
		fn(idCheckedRouter{Router: sub, check: c.check})
	})
}

// Mount puts a handler behind the same chain as an endpoint, or the middlewares
// of its With would be dropped. Only the parameters of the mount pattern are
// checked: a mounted router reads its own.
func (c idCheckedRouter) Mount(pattern string, h http.Handler) { c.endpoint().Mount(pattern, h) }

func (c idCheckedRouter) Handle(pattern string, h http.Handler) { c.endpoint().Handle(pattern, h) }

func (c idCheckedRouter) HandleFunc(pattern string, h http.HandlerFunc) {
	c.endpoint().HandleFunc(pattern, h)
}

func (c idCheckedRouter) Method(method, pattern string, h http.Handler) {
	c.endpoint().Method(method, pattern, h)
}

func (c idCheckedRouter) MethodFunc(method, pattern string, h http.HandlerFunc) {
	c.endpoint().MethodFunc(method, pattern, h)
}

func (c idCheckedRouter) Connect(pattern string, h http.HandlerFunc) {
	c.endpoint().Connect(pattern, h)
}

func (c idCheckedRouter) Delete(pattern string, h http.HandlerFunc) { c.endpoint().Delete(pattern, h) }
func (c idCheckedRouter) Get(pattern string, h http.HandlerFunc)    { c.endpoint().Get(pattern, h) }
func (c idCheckedRouter) Head(pattern string, h http.HandlerFunc)   { c.endpoint().Head(pattern, h) }

func (c idCheckedRouter) Options(pattern string, h http.HandlerFunc) {
	c.endpoint().Options(pattern, h)
}

func (c idCheckedRouter) Patch(pattern string, h http.HandlerFunc) { c.endpoint().Patch(pattern, h) }
func (c idCheckedRouter) Post(pattern string, h http.HandlerFunc)  { c.endpoint().Post(pattern, h) }
func (c idCheckedRouter) Put(pattern string, h http.HandlerFunc)   { c.endpoint().Put(pattern, h) }
func (c idCheckedRouter) Trace(pattern string, h http.HandlerFunc) { c.endpoint().Trace(pattern, h) }

// checkIDList refuses a request whose list of ids holds something that is no
// UUID, the empty string included, before any statement runs: one such value
// fails a statement, and with it the transaction of the whole request. As with
// requireUUIDPath, a server without a database pool takes the ids its store takes.
func (s *Server) checkIDList(ids []string) error {
	if s.txPool == nil {
		return nil
	}
	for _, id := range ids {
		if uuid.Validate(id) != nil {
			return huma.Error400BadRequest(store.MalformedIDMessage)
		}
	}
	return nil
}
