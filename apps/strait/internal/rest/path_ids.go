package rest

import (
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"strait/internal/store"
)

// Every parameter of a route path is a uuid key unless it is named here, so a
// route added later is checked without being told. These are text: a key, a
// reference, and ids a caller, the sign-in service or a worker chooses.
//
// A pipeline version is addressed by text; a job version is a UUID.
var textPathParams = []string{
	"state_key", "memory_key", "step_ref", fieldOrgID, pathParamUserID, "worker_id",
}

// The parameters that middleware finds its resource by. A policy on a resource and the reach of an environment key
// read them by name, so a route about a job, a pipeline or a run uses these and no other.
const (
	pathParamRunID      = "run_id"
	pathParamJobID      = "job_id"
	pathParamPipelineID = "pipeline_id"
	pathParamProjectID  = "project_id"
	pathParamUserID     = "user_id"
)

// isTextPathParam reports whether the parameter takes any text.
func isTextPathParam(name string) bool { return slices.Contains(textPathParams, name) }

// requireUUIDPath answers 400 when an id in the path is no id, before the
// handler or any statement of it runs. The answer is the same for every route and
// every kind of malformed text, a NUL byte included, and the same as request
// validation gives for such an id in a query string or a body. The public id of
// another kind of thing is the 404 of an id that names no row of the caller's.
//
// An id is what uuidOfPathID reads. The handler gets the canonical UUID, so
// that what compares ids as text (a cache key, a channel name, a policy) sees one
// spelling of each.
//
// A parameter that takes any text is decoded the same way, so a name or an id of
// the identity provider is read the same whichever of its characters the client
// encoded. No stored text holds a NUL byte.
//
// A server built without a database pool (a unit test over a mock store) has no
// uuid key to protect and takes the text its store takes beside an id.
func (s *Server) requireUUIDPath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rctx := chi.RouteContext(r.Context())
		if rctx == nil {
			next.ServeHTTP(w, r)
			return
		}
		for i, name := range rctx.URLParams.Keys {
			if name == "*" {
				continue
			}
			value, status, refusal := s.canonicalPathValue(r, name, rctx.URLParams.Values[i])
			if refusal != "" {
				respondError(w, r, status, refusal)
				return
			}
			rctx.URLParams.Values[i] = value
		}
		next.ServeHTTP(w, r)
	})
}

// canonicalPathValue is the one form of a path parameter, or the status and the message the request is refused with.
func (s *Server) canonicalPathValue(r *http.Request, name, value string) (canonical string, status int, refusal string) {
	if isTextPathParam(name) {
		text, ok := decodedPathText(r, value)
		if !ok {
			return "", http.StatusBadRequest, malformedTextMessage
		}
		return text, 0, ""
	}
	id, err := readPathID(r, name, value)
	switch {
	case errors.Is(err, errOtherKind):
		return "", http.StatusNotFound, pathIDs[name].missing
	case err != nil && s.txPool == nil:
		return value, 0, ""
	case err != nil:
		return "", http.StatusBadRequest, store.MalformedIDMessage
	}
	return id, 0, ""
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

// canonicalID is an id as it is compared, with the id of a path among others.
// Text that is no UUID is left for the check that refuses it.
func canonicalID(value string) string {
	if id, ok := canonicalUUID(value); ok {
		return id
	}
	return value
}

// uncheckedPathID is the id of a path parameter for a guard that runs before requireUUIDPath. Text that is no id of the
// parameter is returned as it is, and names nothing.
func uncheckedPathID(r *http.Request, name string) string {
	value := chi.URLParam(r, name)
	if id, ok := canonicalPathID(r, name, value); ok {
		return id
	}
	return value
}

// canonicalPathID is readPathID for a caller that only asks whether the value is an id of the parameter.
func canonicalPathID(r *http.Request, name, value string) (string, bool) {
	id, err := readPathID(r, name, value)
	return id, err == nil
}

// readPathID reads the value of a path parameter as an id and returns its UUID in canonical form. chi matches the
// encoded path of a request that keeps one, and then hands out values still encoded: those are decoded once, so that
// an id is read the same whichever of its characters the client chose to encode.
func readPathID(r *http.Request, name, value string) (string, error) {
	value, ok := decodedPathText(r, value)
	if !ok {
		return "", errNotAnID
	}
	return uuidOfPathID(name, value)
}

const malformedTextMessage = "the path holds text that is not valid"

// decodedPathText decodes the value of a path parameter once, as chi left it. It refuses a NUL byte and text that
// is not UTF-8, which no stored text can equal.
func decodedPathText(r *http.Request, value string) (string, bool) {
	if r.URL.RawPath != "" {
		decoded, err := url.PathUnescape(value)
		if err != nil {
			return "", false
		}
		value = decoded
	}
	return value, utf8.ValidString(value) && !strings.ContainsRune(value, 0)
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
