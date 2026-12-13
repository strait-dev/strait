package api

import (
	"encoding/hex"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

// Every parameter of a route path is a uuid key unless it is named here, so a
// route added later is checked without being told. These are text: a key, a
// reference, and ids a caller, the sign-in service or a worker chooses.
var textPathParams = []string{"eventKey", "prefix", fieldKey, "stepRef", "orgID", "userID", "workerID", "fromVersionID", "toVersionID"}

// pathParamRunID is the parameter of every route about one run.
const pathParamRunID = "runID"

// isTextPathParam reports whether the parameter takes any text. A workflow
// version is addressed by text; a job version of the same name is a UUID.
func isTextPathParam(pattern, name string) bool {
	if name == "versionID" && strings.Contains(pattern, "/workflows/") {
		return true
	}
	return slices.Contains(textPathParams, name)
}

// requireUUIDPath answers 400 when an id in the path is not a UUID, before the
// handler or any statement of it runs. The answer is the same for every route and
// every kind of malformed text, a NUL byte included, and the same as request
// validation gives for such an id in a query string or a body. It says nothing
// about what exists: a UUID that names no row of the caller's is the route's 404.
//
// A UUID is what canonicalUUID reads. The handler gets the canonical form, so
// that what compares ids as text (a cache key, a channel name, a policy) sees one
// spelling of each.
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
				id, ok := canonicalPathID(r, name, rctx.URLParams.Values[i])
				if !ok {
					respondError(w, r, http.StatusBadRequest, store.MalformedIDMessage)
					return
				}
				rctx.URLParams.Values[i] = id
			}
		}
		next.ServeHTTP(w, r)
	})
}

// canonicalUUID reads an id a caller wrote and returns the one form ids are
// compared in. It takes every spelling Postgres's uuid input takes, since a
// spelling left as written names the same row to a statement and another id to a
// comparison in this process, and the urn form google/uuid takes besides.
func canonicalUUID(value string) (string, bool) {
	if uuid.Validate(value) == nil {
		return uuid.MustParse(value).String(), true
	}
	return postgresUUID(value)
}

// postgresUUID reads value as string_to_uuid of Postgres does: 32 hex digits in
// either case, with an optional hyphen after each group of four but the last,
// the whole optionally in braces.
func postgresUUID(value string) (string, bool) {
	if inner, braced := strings.CutPrefix(value, "{"); braced {
		var closed bool
		if value, closed = strings.CutSuffix(inner, "}"); !closed {
			return "", false
		}
	}
	var id uuid.UUID
	for i := range id {
		if len(value) < 2 {
			return "", false
		}
		if _, err := hex.Decode(id[i:i+1], []byte(value[:2])); err != nil {
			return "", false
		}
		value = value[2:]
		if i%2 == 1 && i < len(id)-1 {
			value = strings.TrimPrefix(value, "-")
		}
	}
	if value != "" {
		return "", false
	}
	return id.String(), true
}

// A field of a query or a body named "ids", "..._id" or "..._ids" holds a uuid
// key unless it is named here. These are text: ids a caller, the sign-in service
// or a worker chooses, and a trace id, which only looks like a UUID.
var textIDFields = []string{
	fieldOrgID, "organization_id", fieldUserID, "actor_id", "subject_id", fieldWorkerID, "session_ids",
	"stream_id", fieldRequestID, "trace_id", "external_account_id",
}

func isIDField(name string) bool {
	if name != "ids" && !strings.HasSuffix(name, "_id") && !strings.HasSuffix(name, "_ids") {
		return false
	}
	return !slices.Contains(textIDFields, name)
}

// canonicalID is an id as it is compared, with the id of a path among others.
// Text that is no UUID is left for the check that refuses it.
func canonicalID(value string) string {
	if id, ok := canonicalUUID(value); ok {
		return id
	}
	return value
}

// canonicalIDList is canonicalID for each id of a comma separated list.
func canonicalIDList(value string) string {
	parts := strings.Split(value, ",")
	for i, part := range parts {
		parts[i] = canonicalID(strings.TrimSpace(part))
	}
	return strings.Join(parts, ",")
}

// canonicalPathID reads the value of a path parameter as a UUID and returns it in
// canonical form. chi matches the encoded path of a request that keeps one, and
// then hands out values still encoded: those are decoded once, so that an id is
// read the same whichever of its characters the client chose to encode. A run may
// also be named by its public id, which is how a worker knows it.
func canonicalPathID(r *http.Request, name, value string) (string, bool) {
	if r.URL.RawPath != "" {
		decoded, err := url.PathUnescape(value)
		if err != nil {
			return "", false
		}
		value = decoded
	}
	if name == pathParamRunID {
		value = runUUID(value)
	}
	return canonicalUUID(value)
}

// runUUID reads a run's public id as the UUID it stands for. Any other text is
// left for the check that follows.
func runUUID(value string) string {
	id, err := domain.ParseID(domain.IDPrefixRun, value)
	if err != nil {
		return value
	}
	return id.String()
}

// readRunIDList is checkIDList for a list of runs, each of which may be named by
// its public id as it may be in a path. It leaves sent as it is, so that an answer
// about a run can name it as the caller did.
func (s *Server) readRunIDList(sent []string) ([]string, error) {
	ids := make([]string, len(sent))
	for i, id := range sent {
		ids[i] = runUUID(id)
	}
	if err := s.checkIDList(ids); err != nil {
		return nil, err
	}
	return ids, nil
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

func (c idCheckedRouter) endpoint() chi.Router {
	return c.Router.With(append([]func(http.Handler) http.Handler{c.check}, c.inline...)...)
}

// checkIDList refuses a request whose list of ids holds something that is no
// UUID, the empty string included, before any statement runs: one such value
// fails a statement, and with it the transaction of the whole request. It writes
// each id back in canonical form. As with requireUUIDPath, a server without a
// database pool takes the ids its store takes.
func (s *Server) checkIDList(ids []string) error {
	if s.txPool == nil {
		return nil
	}
	for i, id := range ids {
		canonical, ok := canonicalUUID(id)
		if !ok {
			return huma.Error400BadRequest(store.MalformedIDMessage)
		}
		ids[i] = canonical
	}
	return nil
}
