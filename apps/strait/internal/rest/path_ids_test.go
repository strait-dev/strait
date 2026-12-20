//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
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
		for _, name := range []string{pathParamJobID, pathParamRunID, "job_dependency_id", "state_key", "job_version_id", "pipeline_version_id"} {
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
	r.Route("/jobs/{job_id}", func(r chi.Router) {
		r.With(permission).Get("/", endpoint)
		r.Get("/versions/{job_version_id}", endpoint)
	})
	r.With(permission).Get("/runs/{run_id}/deps/{job_dependency_id}", endpoint)
	r.Group(func(r chi.Router) {
		r.With(permission).Route("/grouped", func(r chi.Router) { r.Post("/{run_id}", endpoint) })
	})
	r.Get("/keys/{state_key}", endpoint)
	r.Get("/pipelines/{pipeline_id}/versions/{pipeline_version_id}", endpoint)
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

	job, run := public(domain.IDPrefixJob, id), public(domain.IDPrefixRun, id)

	t.Run("REST-222 the public id reaches the handler as a UUID", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(database, http.MethodGet, "/jobs/"+job)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, 1, call.handled)
		assert.Equal(t, id, call.params["job_id"])
		assert.Equal(t, id, call.inline["job_id"], "the route's own middleware sees the UUID")
	})

	t.Run("PROTO-014 a run is named by its public id, and a job is not named by that of a run", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(database, http.MethodPost, "/grouped/"+public(domain.IDPrefixRun, id))
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, id, call.params["run_id"])

		rec, call = servePathID(database, http.MethodGet, "/jobs/"+public(domain.IDPrefixRun, id))
		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Zero(t, call.handled)
	})

	t.Run("REST-222 text that is no public id is a 400 before the route's own middleware", func(t *testing.T) {
		t.Parallel()
		for name, segment := range map[string]string{
			"word":                  "job-1",
			"NUL byte":              "a%00b",
			"canonical UUID":        id,
			"upper case UUID":       strings.ToUpper(id),
			"UUID with no hyphens":  strings.ReplaceAll(id, "-", ""),
			"braced UUID":           "%7B" + id + "%7D",
			"UUID as a urn":         "urn%3Auuid%3A" + id,
			"public id then NUL":    job + "%00",
			"not UTF-8":             "%ff%fe",
			"multibyte":             "%C3%BCber",
			"trailing space":        job + "%20",
			"hyphens off one place": "0190c7b20-000-7000-8000-00000000abcd",
			"non hex":               "0190c7b2-0000-7000-8000-00000000abcg",
			"wrong braces":          "x" + id + "x",
			"wrong urn":             "urn:guid:" + id,
			"long":                  strings.Repeat("a", 80),
			"encoded twice":         strings.Replace(job, "_", "%255F", 1),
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
				"/runs/" + run + "/deps/nope", "/runs/nope/deps/" + run,
				"/jobs/" + job + "/versions/nope", "/pipelines/nope/versions/" + id, "/pipelines/" + public(domain.IDPrefixPipeline, id) + "/versions/v2",
			},
			http.MethodPost: {"/grouped/nope"},
		} {
			for _, path := range paths {
				rec, call := servePathID(database, method, path)

				assert.Equal(t, http.StatusBadRequest, rec.Code, path)
				assert.Zero(t, call.handled, path)
			}
		}
		rec, call := servePathID(database, http.MethodPost, "/grouped/"+run)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.True(t, call.inlineOK, "a route group keeps its own middleware")
	})

	t.Run("REST-223 a text parameter takes any text", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(database, http.MethodGet, "/keys/order.created")
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "order.created", call.params["state_key"])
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
		r.Mount("/jobs/{job_id}/files", mounted)
		serve := func(path string) int {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
			return rec.Code
		}

		assert.Equal(t, http.StatusForbidden, serve("/denied"))
		assert.Equal(t, http.StatusForbidden, serve("/denied/deeper"))
		assert.Equal(t, http.StatusBadRequest, serve("/jobs/nope/files/a"))
		assert.Zero(t, reached)
		assert.Equal(t, http.StatusOK, serve("/jobs/"+job+"/files/a"))
		assert.Equal(t, 1, reached)
	})

	t.Run("REST-222 a server with no database pool takes the ids its store takes", func(t *testing.T) {
		t.Parallel()
		rec, call := servePathID(&Server{}, http.MethodGet, "/jobs/job-1")

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "job-1", call.params["job_id"])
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
		mux.Route("/v2", func(r chi.Router) {
			r.Route("/jobs/{job_id}", func(r chi.Router) { r.Post("/clone", record) })
			r.Post("/pipelines/{pipeline_id}/steps/{step_ref}", record)
			r.Post("/pipelines/{pipeline_id}/versions/{pipeline_version_id}", record)
		})
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil))
		return seen
	}

	t.Run("REST-258 a uuid parameter is canonical", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "/v2/jobs/"+id+"/clone", pathOf("/v2/jobs/"+strings.ToUpper(id)+"/clone"))
	})
	t.Run("REST-258 a text parameter keeps its spelling", func(t *testing.T) {
		t.Parallel()
		upper := strings.ToUpper(id)
		assert.Equal(t, "/v2/pipelines/"+id+"/steps/Order.Created", pathOf("/v2/pipelines/"+upper+"/steps/Order.Created"))
		assert.Equal(t, "/v2/pipelines/"+id+"/versions/"+id, pathOf("/v2/pipelines/"+upper+"/versions/"+upper))
	})
}

// TestRunTokenReachesItsOwnRun pins that a run token reaches its run by the
// public id, and nothing by another id or a bare UUID.
func TestRunTokenReachesItsOwnRun(t *testing.T) {
	t.Parallel()

	const id = "0190c7b2-0000-7000-8000-00000000abcd"
	const other = "0190c7b2-0000-7000-8000-00000000beef"
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = noPool{}

	serve := func(segment string) (int, string) {
		var seen string
		mux := chi.NewRouter()
		var r chi.Router = idCheckedRouter{Router: mux, check: srv.requireUUIDPath}
		r.Route("/v2/sdk/runs/{run_id}", func(r chi.Router) {
			r.Use(srv.runTokenAuth)
			r.Get("/payload", func(_ http.ResponseWriter, r *http.Request) { seen = chi.URLParam(r, "run_id") })
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/sdk/runs/"+segment+"/payload", nil)
		req.Header.Set("Authorization", "Bearer "+generateRunToken(t, id))
		mux.ServeHTTP(rec, req)
		return rec.Code, seen
	}

	t.Run("REST-259 its own run", func(t *testing.T) {
		t.Parallel()

		code, seen := serve(public(domain.IDPrefixRun, id))

		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, id, seen)
	})
	t.Run("REST-259 its own run as a bare UUID is not an id", func(t *testing.T) {
		t.Parallel()

		code, seen := serve(id)

		assert.Equal(t, http.StatusBadRequest, code)
		assert.Empty(t, seen)
	})
	for name, segment := range map[string]string{
		"its own UUID, braced": "%7B" + id + "%7D",
		"another run":          other,
		"another run, public":  public(domain.IDPrefixRun, other),
		"a public job id":      strings.Replace(public(domain.IDPrefixRun, id), "run_", "job_", 1),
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

func public(prefix domain.IDPrefix, id string) string { return publicid.Encode(prefix, id) }
