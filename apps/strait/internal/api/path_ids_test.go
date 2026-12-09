package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
)

// noPool stands for the pool a database-backed server has.
type noPool struct{}

func (noPool) Begin(context.Context) (pgx.Tx, error) { return nil, nil } //nolint:nilnil // never called

func pathIDRouter(s *Server, handled *int) http.Handler {
	r := chi.NewRouter()
	r.Route("/jobs/{jobID}", func(r chi.Router) {
		r.Use(s.requireUUIDPath("jobID"))
		r.Get("/", func(w http.ResponseWriter, _ *http.Request) { *handled++; w.WriteHeader(http.StatusOK) })
	})
	r.With(s.requireUUIDPath("runID", "depID")).Get("/runs/{runID}/deps/{depID}", func(w http.ResponseWriter, _ *http.Request) {
		*handled++
		w.WriteHeader(http.StatusOK)
	})
	r.Get("/keys/{key}", func(w http.ResponseWriter, _ *http.Request) { *handled++; w.WriteHeader(http.StatusOK) })
	return r
}

func TestRequireUUIDPath(t *testing.T) {
	t.Parallel()

	const id = "0190c7b2-0000-7000-8000-00000000abcd"
	database := &Server{txPool: noPool{}}

	t.Run("REST-222 a UUID in either case reaches the handler", func(t *testing.T) {
		t.Parallel()
		for _, segment := range []string{id, "0190C7B2-0000-7000-8000-00000000ABCD"} {
			var handled int
			rec := httptest.NewRecorder()
			pathIDRouter(database, &handled).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs/"+segment, nil))

			assert.Equal(t, http.StatusOK, rec.Code, segment)
			assert.Equal(t, 1, handled, segment)
		}
	})

	t.Run("REST-222 text that is no UUID is a 404 and the handler never runs", func(t *testing.T) {
		t.Parallel()
		for name, segment := range map[string]string{
			"word":                  "job-1",
			"NUL byte":              "a%00b",
			"UUID then NUL":         id + "%00",
			"not UTF-8":             "%ff%fe",
			"multibyte":             "%C3%BCber",
			"no hyphens":            "0190c7b200007000800000000000abcd",
			"braced":                "%7B" + id + "%7D",
			"urn":                   "urn:uuid:" + id,
			"trailing space":        id + "%20",
			"hyphens off one place": "0190c7b20-000-7000-8000-00000000abcd",
			"non hex":               "0190c7b2-0000-7000-8000-00000000abcg",
			"long":                  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		} {
			var handled int
			rec := httptest.NewRecorder()
			pathIDRouter(database, &handled).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs/"+segment, nil))

			assert.Equal(t, http.StatusNotFound, rec.Code, name)
			assert.Equal(t, "not found", decodeAPIError(t, rec).Message, name)
			assert.Zero(t, handled, name)
		}
	})

	t.Run("REST-222 every named parameter is checked", func(t *testing.T) {
		t.Parallel()
		for _, path := range []string{"/runs/" + id + "/deps/nope", "/runs/nope/deps/" + id} {
			var handled int
			rec := httptest.NewRecorder()
			pathIDRouter(database, &handled).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))

			assert.Equal(t, http.StatusNotFound, rec.Code, path)
			assert.Zero(t, handled, path)
		}
	})

	t.Run("REST-223 a parameter nobody names takes any text", func(t *testing.T) {
		t.Parallel()
		var handled int
		rec := httptest.NewRecorder()
		pathIDRouter(database, &handled).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/keys/order.created", nil))

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, 1, handled)
	})

	t.Run("REST-222 a server with no database pool takes the ids its store takes", func(t *testing.T) {
		t.Parallel()
		var handled int
		rec := httptest.NewRecorder()
		pathIDRouter(&Server{}, &handled).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs/job-1", nil))

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, 1, handled)
	})
}
