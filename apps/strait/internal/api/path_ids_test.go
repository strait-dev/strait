//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// noPool stands for the pool a database-backed server has.
type noPool struct{}

func (noPool) Begin(context.Context) (pgx.Tx, error) { return nil, nil }

// pathIDCall is what the endpoint and its own middleware saw of one request.
type pathIDCall struct {
	handled  int
	params   map[string]string
	inline   map[string]string
	inlineOK bool
}

// pathIDRouter registers routes of every shape routes() uses on the router
// that checks ids.
func pathIDRouter(s *Server, call *pathIDCall) http.Handler {
	read := func(r *http.Request) map[string]string {
		params := map[string]string{}
		for _, name := range []string{"jobID", "runID", "depID", "key", "versionID"} {
			if value := chi.URLParam(r, name); value != "" {
				params[name] = value
			}
		}
		return params
	}
	endpoint := func(w http.ResponseWriter, r *http.Request) {
		call.handled++
		call.params = read(r)
		w.WriteHeader(http.StatusOK)
	}
	permission := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			call.inlineOK = true
			call.inline = read(r)
			next.ServeHTTP(w, r)
		})
	}

	mux := chi.NewRouter()
	var r chi.Router = idCheckedRouter{Router: mux, check: s.requireUUIDPath}
	r.Route("/jobs/{jobID}", func(r chi.Router) {
		r.With(permission).Get("/", endpoint)
		r.Get("/versions/{versionID}", endpoint)
	})
	r.With(permission).Get("/runs/{runID}/deps/{depID}", endpoint)
	r.Group(func(r chi.Router) {
		r.With(permission).Route("/grouped", func(r chi.Router) { r.Post("/{runID}", endpoint) })
	})
	r.Get("/keys/{key}", endpoint)
	r.Get("/workflows/{runID}/versions/{versionID}", endpoint)
	return mux
}

func servePathID(s *Server, method, path string) (*httptest.ResponseRecorder, *pathIDCall) {
	call := &pathIDCall{}
	rec := httptest.NewRecorder()
	pathIDRouter(s, call).ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), method, path, nil))
	return rec, call
}

func TestRequireUUIDPath(t *testing.T) {
	t.Parallel()

	const id = "0190c7b2-0000-7000-8000-00000000abcd"
	database := &Server{txPool: noPool{}}

	t.Run("REST-222 every spelling of a UUID reaches the handler in canonical form", func(t *testing.T) {
		t.Parallel()
		compact := strings.ReplaceAll(id, "-", "")
		for name, segment := range map[string]string{
			"canonical":  id,
			"upper case": strings.ToUpper(id),
			"no hyphens": compact,
			"braced":     "%7B" + id + "%7D",
			"urn":        "urn:uuid:" + id,
			// The next ones leave the request with an encoded path of its own.
			"braced, encoded in lower case": "%7b" + id + "%7d",
			"urn with encoded colons":       "urn%3Auuid%3A" + id,
		} {
			rec, call := servePathID(database, http.MethodGet, "/jobs/"+segment)

			assert.Equal(t, http.StatusOK, rec.Code, name)
			assert.Equal(t, 1, call.handled, name)
			assert.Equal(t, id, call.params["jobID"], name)
			assert.Equal(t, id, call.inline["jobID"], "the route's own middleware sees the canonical id: %s", name)
		}
	})

	t.Run("PROTO-014 a run is also named by its public id, and nothing else is", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(database, http.MethodPost, "/grouped/"+publicRunID(t, id))
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, id, call.params["runID"])

		rec, call = servePathID(database, http.MethodGet, "/jobs/"+publicRunID(t, id))
		assert.Equal(t, http.StatusBadRequest, rec.Code)
		assert.Zero(t, call.handled)
	})

	t.Run("REST-222 text that is no UUID is a 400 before the route's own middleware", func(t *testing.T) {
		t.Parallel()
		for name, segment := range map[string]string{
			"word":                  "job-1",
			"NUL byte":              "a%00b",
			"UUID then NUL":         id + "%00",
			"not UTF-8":             "%ff%fe",
			"multibyte":             "%C3%BCber",
			"trailing space":        id + "%20",
			"hyphens off one place": "0190c7b20-000-7000-8000-00000000abcd",
			"non hex":               "0190c7b2-0000-7000-8000-00000000abcg",
			"wrong braces":          "x" + id + "x",
			"wrong urn":             "urn:guid:" + id,
			"long":                  strings.Repeat("a", 80),
			"encoded twice":         "%257B" + id + "%257D",
		} {
			rec, call := servePathID(database, http.MethodGet, "/jobs/"+segment)

			require.Equal(t, http.StatusBadRequest, rec.Code, name)
			assert.Equal(t, APIError{Code: ErrorCodeBadRequest, Message: store.MalformedIDMessage}, decodeAPIError(t, rec), name)
			assert.Zero(t, call.handled, name)
			assert.False(t, call.inlineOK, name)
		}
	})

	t.Run("REST-222 every parameter of a route is checked, however it was registered", func(t *testing.T) {
		t.Parallel()
		for method, paths := range map[string][]string{
			http.MethodGet: {
				"/runs/" + id + "/deps/nope", "/runs/nope/deps/" + id,
				"/jobs/" + id + "/versions/nope", "/workflows/nope/versions/v2",
			},
			http.MethodPost: {"/grouped/nope"},
		} {
			for _, path := range paths {
				rec, call := servePathID(database, method, path)

				assert.Equal(t, http.StatusBadRequest, rec.Code, path)
				assert.Zero(t, call.handled, path)
			}
		}
		rec, call := servePathID(database, http.MethodPost, "/grouped/"+id)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.True(t, call.inlineOK, "a route group keeps its own middleware")
	})

	t.Run("REST-223 a text parameter takes any text", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(database, http.MethodGet, "/keys/order.created")
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "order.created", call.params["key"])

		rec, call = servePathID(database, http.MethodGet, "/workflows/"+id+"/versions/v2")
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "v2", call.params["versionID"])
	})

	t.Run("REST-256 a mount keeps the middlewares of its With", func(t *testing.T) {
		t.Parallel()
		deny := func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
		}
		reached := 0
		mounted := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reached++
			w.WriteHeader(http.StatusOK)
		})
		mux := chi.NewRouter()
		var r chi.Router = idCheckedRouter{Router: mux, check: database.requireUUIDPath}
		r.With(deny).Mount("/denied", mounted)
		r.Mount("/jobs/{jobID}/files", mounted)
		serve := func(path string) int {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
			return rec.Code
		}

		assert.Equal(t, http.StatusForbidden, serve("/denied"))
		assert.Equal(t, http.StatusForbidden, serve("/denied/deeper"))
		assert.Equal(t, http.StatusBadRequest, serve("/jobs/nope/files/a"))
		assert.Zero(t, reached)
		assert.Equal(t, http.StatusOK, serve("/jobs/"+id+"/files/a"))
		assert.Equal(t, 1, reached)
	})

	t.Run("REST-222 a server with no database pool takes the ids its store takes", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(&Server{}, http.MethodGet, "/jobs/job-1")

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "job-1", call.params["jobID"])
	})
}

// TestIdempotencyPath pins which parts of a path two spellings of a request share.
func TestIdempotencyPath(t *testing.T) {
	t.Parallel()

	const id = "0190c7b2-0000-7000-8000-00000000abcd"
	pathOf := func(path string) string {
		var seen string
		mux := chi.NewRouter()
		record := func(_ http.ResponseWriter, r *http.Request) { seen = idempotencyPath(r) }
		mux.Route("/v1", func(r chi.Router) {
			r.Route("/jobs/{jobID}", func(r chi.Router) { r.Post("/clone", record) })
			r.Post("/events/{eventKey}/send", record)
			r.Post("/workflows/{workflowID}/versions/{versionID}", record)
		})
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil))
		return seen
	}

	t.Run("REST-258 a uuid parameter is canonical", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "/v1/jobs/"+id+"/clone", pathOf("/v1/jobs/"+strings.ToUpper(id)+"/clone"))
	})
	t.Run("REST-258 a text parameter keeps its spelling", func(t *testing.T) {
		t.Parallel()
		upper := strings.ToUpper(id)
		assert.Equal(t, "/v1/events/"+upper+"/send", pathOf("/v1/events/"+upper+"/send"))
		assert.Equal(t, "/v1/workflows/"+id+"/versions/"+upper, pathOf("/v1/workflows/"+upper+"/versions/"+upper))
	})
}

func publicRunID(t *testing.T, id string) string {
	t.Helper()
	public, err := domain.EncodeID(domain.IDPrefixRun, uuid.MustParse(id))
	require.NoError(t, err)
	return public
}

// TestRunTokenAuthComparesTheRunNotItsSpelling pins that a run token reaches its
// run however the path writes the id, and no other run.
func TestRunTokenAuthComparesTheRunNotItsSpelling(t *testing.T) {
	t.Parallel()

	const id = "0190c7b2-0000-7000-8000-00000000abcd"
	const other = "0190c7b2-0000-7000-8000-00000000beef"
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = noPool{}

	serve := func(segment string) (int, string) {
		var seen string
		mux := chi.NewRouter()
		var r chi.Router = idCheckedRouter{Router: mux, check: srv.requireUUIDPath}
		r.Route("/sdk/v1/runs/{runID}", func(r chi.Router) {
			r.Use(srv.runTokenAuth)
			r.Get("/payload", func(_ http.ResponseWriter, r *http.Request) { seen = chi.URLParam(r, "runID") })
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sdk/v1/runs/"+segment+"/payload", nil)
		req.Header.Set("Authorization", "Bearer "+generateRunToken(t, id))
		mux.ServeHTTP(rec, req)
		return rec.Code, seen
	}

	for name, segment := range map[string]string{
		"canonical":                     id,
		"upper case":                    strings.ToUpper(id),
		"no hyphens":                    strings.ReplaceAll(id, "-", ""),
		"braced":                        "{" + id + "}",
		"braced, encoded":               "%7B" + id + "%7D",
		"braced, encoded in lower case": "%7b" + id + "%7d",
		"urn":                           "urn:uuid:" + id,
		"urn with encoded colons":       "urn%3Auuid%3A" + id,
		"public id":                     publicRunID(t, id),
	} {
		t.Run("REST-259 "+name, func(t *testing.T) {
			t.Parallel()

			code, seen := serve(segment)

			assert.Equal(t, http.StatusOK, code)
			assert.Equal(t, id, seen)
		})
	}
	for name, segment := range map[string]string{
		"another run":          other,
		"another run, spelled": "urn%3Auuid%3A" + other,
		"another run, public":  publicRunID(t, other),
		"a public job id":      strings.Replace(publicRunID(t, id), "run_", "job_", 1),
		"text that is no uuid": "nope",
		"encoded twice":        "%257B" + id + "%257D",
	} {
		t.Run("REST-270 "+name+" is refused", func(t *testing.T) {
			t.Parallel()

			code, seen := serve(segment)

			assert.Equal(t, http.StatusForbidden, code)
			assert.Empty(t, seen)
		})
	}
}
