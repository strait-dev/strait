package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// TestSecurityOversizeBodies sends a body one byte over the limit to every
// route that takes one.
//
//nolint:tparallel // counts the writes on the store the server shares.
func TestSecurityOversizeBodies(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)
	limit := int(srv.maxRequestBodySize)
	require.Positive(t, limit)

	//nolint:paralleltest // counts the writes on the store the server shares.
	t.Run("SEC-076 a body over the limit is refused with 413 on every write route and writes nothing", func(t *testing.T) {
		bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
		pad := `{"padding":"` + strings.Repeat("a", limit) + `"}`
		require.Greater(t, len(pad), limit)

		checked := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				continue
			}
			if bodies.forRoute(rt.Method, rt.Route) == "" {
				continue
			}
			path, _ := secSweepPath(rt.Route)
			start := st.callCount()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepOwner, pad))
			checked++
			assert.Equal(t, http.StatusRequestEntityTooLarge, w.Code, "%s", secSweepName(rt))
			assert.Empty(t, st.mutationsSince(start), "%s wrote after an oversize body", secSweepName(rt))
		}
		assert.Greater(t, checked, 50, "the sweep must reach the write routes")
	})

	//nolint:paralleltest // counts the writes on the store the server shares.
	t.Run("SEC-076 a body at the limit is read in full, and a chunked body is cut at the limit", func(t *testing.T) {
		const chunk = 64 * 1024
		var sent atomic.Int64
		body := readerFunc(func(p []byte) (int, error) {
			n := min(len(p), chunk)
			for i := range n {
				p[i] = 'a'
			}
			sent.Add(int64(n))
			return n, nil
		})
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", body)
		r.ContentLength = -1
		r.Header.Set("X-Internal-Secret", "test-secret-value")
		r.Header.Set("X-Project-Id", secSweepOwner)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		assert.GreaterOrEqual(t, w.Code, 400)
		assert.Less(t, sent.Load(), int64(limit)*4, "the server stops reading near the limit instead of draining an endless body")
	})
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// TestSecurityPayloadCaps checks the size cap on payload fields.
func TestSecurityPayloadCaps(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T) (*Server, *atomic.Int32) {
		t.Helper()
		var enqueued atomic.Int32
		ms := &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30, Version: 1, VersionID: "jv-1"}, nil
			},
			GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
				return &domain.EventSource{ID: "src-1", ProjectID: projectID, Name: name, Enabled: true}, nil
			},
		}
		mq := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued.Add(1)
			run.ID = "run-1"
			return nil
		}}
		srv := NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret:      "test-secret-value",
				JWTSigningKey:       testJWTSigningKey,
				MaxBulkTriggerItems: 500,
				MaxRequestBodySize:  16 * 1024 * 1024,
				// A payload at the cap takes longer than the default request timeout under -race -cover.
				RequestTimeout: 10 * time.Minute,
			},
			Store: ms,
			Queue: mq,
		})
		closeOnCleanup(t, srv)
		return srv, &enqueued
	}

	// payloadOfSize returns a JSON object whose encoded length is exactly n.
	payloadOfSize := func(n int) string {
		const frame = `{"b":""}`
		return `{"b":"` + strings.Repeat("a", n-len(frame)) + `"}`
	}

	t.Run("SEC-078 a run payload at the cap is accepted and one byte over is refused", func(t *testing.T) {
		t.Parallel()

		srv, enqueued := newServer(t)

		at := fmt.Sprintf(`{"payload":%s}`, payloadOfSize(maxPayloadSize))
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger", at))
		require.Less(t, w.Code, 300, w.Body.String())
		before := enqueued.Load()

		over := fmt.Sprintf(`{"payload":%s}`, payloadOfSize(maxPayloadSize+1))
		w = httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger", over))
		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Contains(t, w.Body.String(), "payload too large")
		assert.Equal(t, before, enqueued.Load(), "an oversize payload must not enqueue a run")
	})

	t.Run("SEC-078 an event payload over the cap is refused and dispatches nothing", func(t *testing.T) {
		t.Parallel()

		srv, enqueued := newServer(t)

		over := fmt.Sprintf(`{"source":"my-source","project_id":"proj-1","payload":%s}`, payloadOfSize(maxPayloadSize+1))
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/events/dispatch", over))
		assert.GreaterOrEqual(t, w.Code, 400)
		assert.Less(t, w.Code, 500)
		assert.Zero(t, enqueued.Load())
	})

	t.Run("SEC-078 every route with a payload field refuses a payload over the cap", func(t *testing.T) {
		t.Parallel()

		st := newSecSweepStore()
		cfg := &config.Config{
			InternalSecret:      "test-secret-value",
			JWTSigningKey:       testJWTSigningKey,
			MaxBulkTriggerItems: 500,
			MaxRequestBodySize:  16 * 1024 * 1024,
		}
		srv := NewServer(ServerDeps{
			Config:         cfg,
			Workflows:      newSweepWorkflows(t, cfg),
			Store:          st.APIStoreMock,
			Queue:          &mockQueue{},
			PubSub:         &mockPublisher{},
			PipelineEngine: secSweepEngine{t: t},
		})
		closeOnCleanup(t, srv)
		bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
		bodies.projectValue = secSweepOwner

		big := strings.Repeat("a", maxPayloadSize+1)
		checked := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				continue
			}
			if !secSweepBodyHasProperty(bodies, rt.Method, rt.Route, "payload") {
				continue
			}
			var doc map[string]any
			if json.Unmarshal([]byte(bodies.forRoute(rt.Method, rt.Route)), &doc) != nil {
				continue
			}
			doc["payload"] = map[string]any{"blob": big}
			encoded, err := json.Marshal(doc)
			require.NoError(t, err)

			path, _ := secSweepPath(rt.Route)
			start := st.callCount()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepOwner, string(encoded)))
			checked++
			assert.GreaterOrEqual(t, w.Code, 400, "%s accepted a payload over the cap", secSweepName(rt))
			assert.Less(t, w.Code, 500, "%s", secSweepName(rt))
			assert.Empty(t, st.mutationsSince(start), "%s wrote an oversize payload", secSweepName(rt))
		}
		assert.Greater(t, checked, 5, "the sweep must reach the routes that take a payload")
	})

	t.Run("SEC-078 a batch over the item cap is refused", func(t *testing.T) {
		t.Parallel()

		srv, enqueued := newServer(t)

		items := make([]string, 501)
		for i := range items {
			items[i] = `{"payload":{}}`
		}
		body := `{"items":[` + strings.Join(items, ",") + `]}`
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk", body))
		assert.GreaterOrEqual(t, w.Code, 400)
		assert.Less(t, w.Code, 500)
		assert.Zero(t, enqueued.Load())
	})
}

// secSweepBodyHasProperty reports whether the JSON request body of an
// operation declares a top-level property named name.
func secSweepBodyHasProperty(b *secSweepBodies, method, route, name string) bool {
	paths, _ := b.doc["paths"].(map[string]any)
	item, _ := paths[strings.TrimSuffix(route, "/")].(map[string]any)
	if item == nil {
		item, _ = paths[route].(map[string]any)
	}
	op, _ := item[strings.ToLower(method)].(map[string]any)
	rb, _ := op["requestBody"].(map[string]any)
	content, _ := rb["content"].(map[string]any)
	js, _ := content["application/json"].(map[string]any)
	schema, _ := js["schema"].(map[string]any)
	if schema == nil {
		return false
	}
	props, _ := b.resolve(schema)["properties"].(map[string]any)
	_, ok := props[name]
	return ok
}

// TestSecurityEventSourcePayloads sends hostile JSON to the event dispatch
// route: nesting, size, and text encodings that confuse parsers.
func TestSecurityEventSourcePayloads(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T) (*Server, *atomic.Int32, *atomic.Value) {
		t.Helper()
		var enqueued atomic.Int32
		var lastPayload atomic.Value
		ms := &APIStoreMock{
			GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
				return &domain.EventSource{ID: "src-1", ProjectID: projectID, Name: name, Enabled: true}, nil
			},
			ListEventSubscriptionsBySourceFunc: func(_ context.Context, _ store.TenantScope, _ string) ([]domain.EventSubscription, error) {
				return []domain.EventSubscription{{ID: "sub-1", SourceID: "src-1", TargetType: "job", TargetID: "job-1", Enabled: true}}, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, Enabled: true, Version: 1, VersionID: "jv-1", ProjectID: "proj-1"}, nil
			},
		}
		mq := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued.Add(1)
			lastPayload.Store(append(json.RawMessage(nil), run.Payload...))
			run.ID = "run-1"
			return nil
		}}
		return newTestServer(t, ms, mq, nil), &enqueued, &lastPayload
	}
	dispatch := func(srv *Server, payload string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/events/dispatch", `{"source":"my-source","project_id":"proj-1","payload":`+payload+`}`))
		return w
	}

	t.Run("SEC-069 deeply nested JSON is refused without dispatching", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, _ := newServer(t)
		for _, depth := range []int{10001, 100000} {
			payload := strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth)
			w := dispatch(srv, payload)
			assert.GreaterOrEqual(t, w.Code, 400, "depth %d", depth)
			assert.Less(t, w.Code, 500, "depth %d", depth)
		}
		assert.Zero(t, enqueued.Load(), "a payload nested past the decoder limit dispatches nothing")
	})

	t.Run("SEC-069 a payload over the body limit is refused with 413 and dispatches nothing", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, _ := newServer(t)
		w := dispatch(srv, `{"data":"`+strings.Repeat("x", 2<<20)+`"}`)
		assert.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
		assert.Zero(t, enqueued.Load())
	})

	t.Run("SEC-069 a huge array and a wide object are handled within the body limit", func(t *testing.T) {
		t.Parallel()

		srv, _, _ := newServer(t)
		var arr bytes.Buffer
		arr.WriteString("[")
		for i := range 200000 {
			if i > 0 {
				arr.WriteString(",")
			}
			arr.WriteString("1")
		}
		arr.WriteString("]")
		assert.Less(t, dispatch(srv, arr.String()).Code, 500)

		var obj bytes.Buffer
		obj.WriteString("{")
		for i := range 50000 {
			if i > 0 {
				obj.WriteString(",")
			}
			fmt.Fprintf(&obj, `"k%d":%d`, i, i)
		}
		obj.WriteString("}")
		assert.Less(t, dispatch(srv, obj.String()).Code, 500)
	})

	t.Run("SEC-069 text encoding tricks are carried as data or refused, never a server error", func(t *testing.T) {
		t.Parallel()

		srv, _, _ := newServer(t)
		for name, payload := range map[string]string{
			"right-to-left override":  "{\"a\":\"\u202egnp.exe\"}",
			"zero width and BOM":      "{\"a\":\"\u200b\u200d\ufeffx\"}",
			"escaped lone surrogate":  `{"a":"\ud800"}`,
			"escaped NUL":             `{"a":"\u0000"}`,
			"overlong escaped slash":  `{"a":"\/\/"}`,
			"duplicate keys":          `{"a":1,"a":2}`,
			"proto key":               `{"__proto__":{"admin":true},"constructor":{"prototype":{}}}`,
			"huge number":             `{"a":1e999999}`,
			"deep number exponent":    `{"a":-0.000000000000000000000000000000000000001e-9999}`,
			"invalid utf-8 in string": "{\"a\":\"\xff\xfe\"}",
			"raw control character":   "{\"a\":\"line\nbreak\"}",
			"trailing garbage":        `{"a":1}{"b":2}`,
			"comment":                 `{"a":1 /* c */}`,
		} {
			w := dispatch(srv, payload)
			assert.Less(t, w.Code, 500, "%s: %s", name, w.Body.String())
		}
	})

	t.Run("SEC-069 a lone surrogate or invalid UTF-8 is not stored as raw bytes the receiver cannot decode", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, last := newServer(t)
		for _, payload := range []string{`{"a":"\ud800"}`, "{\"a\":\"\xff\xfe\"}"} {
			w := dispatch(srv, payload)
			require.Less(t, w.Code, 500)
			if enqueued.Load() == 0 {
				continue
			}
			stored, _ := last.Load().(json.RawMessage)
			assert.True(t, json.Valid(stored), "a dispatched payload must be valid JSON, got %q", stored)
		}
	})
}

// secListLimitCaps names the list routes whose cap is not the shared page
// cap, with the largest row count each may ask the store for.
var secListLimitCaps = map[string]int64{
	"GET /v1/audit/deadletter":       200,
	"GET /v1/runs/{runID}/resources": 1000,
}

// secLimitApprovals records the rows the approval lists ask their service for,
// as the store does for the other lists.
type secLimitApprovals struct {
	ApprovalService

	st *secSweepStore
}

func (a secLimitApprovals) List(_ context.Context, _ store.TenantScope, _ access.Actor, f approvals.Filter) ([]approvals.View, error) {
	a.asked("approvals.List", f.Limit)
	return nil, nil
}

func (a secLimitApprovals) Routes(_ context.Context, _ store.ProjectScope, limit int, _ string) ([]approvals.Route, error) {
	a.asked("approvals.Routes", limit)
	return nil, nil
}

func (a secLimitApprovals) asked(method string, limit int) {
	a.st.mu.Lock()
	defer a.st.mu.Unlock()
	a.st.calls = append(a.st.calls, secSweepCall{Method: method, Ints: []int64{int64(limit)}})
}

// TestSecurityListLimits asks every list route for far more rows than the
// cap allows.
//
//nolint:tparallel // the cases read the calls of the store the server shares.
func TestSecurityListLimits(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)
	srv.approvals = secLimitApprovals{st: st}

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-079 limit=1e9 is clamped to the page cap on every list route", func(t *testing.T) {
		var listRoutes []secSweepRoute
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method == http.MethodGet && secSweepHasQuery(srv, rt, "limit") && !secSecretsStream(rt.Route) {
				listRoutes = append(listRoutes, rt)
			}
		}
		require.Greater(t, len(listRoutes), 20, "the spec must name the list routes")

		for _, rt := range listRoutes {
			path, _ := secSweepPath(rt.Route)
			start := st.callCount()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, secSweepRequest(rt.Method, path+"?limit=1000000000", secSweepOwner, ""))
			assert.Less(t, w.Code, 500, "%s", secSweepName(rt))

			bound := int64(maxPageLimit + 1)
			if limit, ok := secListLimitCaps[secSweepName(rt)]; ok {
				bound = limit
			}
			st.mu.Lock()
			for _, c := range st.calls[start:] {
				for _, n := range c.Ints {
					assert.LessOrEqual(t, n, bound, "%s asked the store for %d rows via %s", secSweepName(rt), n, c.Method)
				}
			}
			st.mu.Unlock()
		}
	})

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-079 a zero, negative, fractional, or non-numeric limit is refused", func(t *testing.T) {
		for _, limit := range []string{"0", "-1", "-1000000000", "1.5", "1e9", "NaN", "abc", "9999999999999999999999", "%00"} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, secSweepRequest(http.MethodGet, "/v1/jobs?limit="+limit, secSweepOwner, ""))
			assert.GreaterOrEqual(t, w.Code, 400, "limit=%s", limit)
			assert.Less(t, w.Code, 500, "limit=%s", limit)
		}
	})

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-079 the page limit parser clamps and refuses", func(t *testing.T) {
		limit, _, err := parsePaginationFromStrings("1000000000", "")
		require.NoError(t, err)
		assert.Equal(t, maxPageLimit, limit)

		limit, _, err = parsePaginationFromStrings("", "")
		require.NoError(t, err)
		assert.Equal(t, defaultPageLimit, limit)

		for _, bad := range []string{"0", "-5", "x", "1.5", "99999999999999999999"} {
			_, _, err = parsePaginationFromStrings(bad, "")
			assert.Error(t, err, "limit=%s", bad)
		}
	})
}

// secSweepHasQuery reports whether the OpenAPI operation for rt declares a
// query parameter named name.
func secSweepHasQuery(srv *Server, rt secSweepRoute, name string) bool {
	var doc map[string]any
	if json.Unmarshal(srv.cachedOpenAPISpec, &doc) != nil {
		return false
	}
	paths, _ := doc["paths"].(map[string]any)
	item, _ := paths[strings.TrimSuffix(rt.Route, "/")].(map[string]any)
	if item == nil {
		item, _ = paths[rt.Route].(map[string]any)
	}
	op, _ := item[strings.ToLower(rt.Method)].(map[string]any)
	params, _ := op["parameters"].([]any)
	for _, p := range params {
		param, _ := p.(map[string]any)
		if param["in"] == "query" && param["name"] == name {
			return true
		}
	}
	return false
}

// secProjectLimit refuses creates for the projects named in over.
type secProjectLimit struct {
	mu   sync.Mutex
	over map[string]bool
	seen map[string]int
}

func (l *secProjectLimit) LockCreate(context.Context, usage.DBTX, string, usage.LimitKey) error {
	return nil
}

func (l *secProjectLimit) AdmitCreate(_ context.Context, _ usage.DBTX, scopeID string, key usage.LimitKey) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen == nil {
		l.seen = map[string]int{}
	}
	l.seen[scopeID]++
	if l.over[scopeID] {
		return &usage.OverLimitError{ProjectID: scopeID, Kind: string(key), Limit: 1, Used: 1}
	}
	return nil
}

func (l *secProjectLimit) AdmitSubscription(ctx context.Context, tx usage.DBTX, projectID, _ string) error {
	return l.AdmitCreate(ctx, tx, projectID, usage.LimitSubscriptionsPerSource)
}

// TestSecurityNoisyNeighbor shows one project reaching its limits leaves
// another project's requests admitted.
func TestSecurityNoisyNeighbor(t *testing.T) {
	t.Parallel()

	t.Run("SEC-081 a project at its limit is refused while another project is admitted", func(t *testing.T) {
		t.Parallel()

		var created sync.Map
		ms := &APIStoreMock{
			CreateEnvironmentFunc: func(_ context.Context, _ store.ProjectScope, env *domain.Environment) error {
				created.Store(env.ProjectID, true)
				return nil
			},
		}
		limit := &secProjectLimit{over: map[string]bool{"proj-noisy": true}}
		srv := newResourceLimitServer(t, ms, limit)

		create := func(project string) *httptest.ResponseRecorder {
			w := httptest.NewRecorder()
			body := fmt.Sprintf(`{"project_id":%q,"name":"Staging","slug":"staging"}`, project)
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/", body, project))
			return w
		}

		for range 5 {
			assert.Equal(t, http.StatusTooManyRequests, create("proj-noisy").Code)
		}
		for range 5 {
			assert.Less(t, create("proj-quiet").Code, 300, "the quiet project is unaffected")
		}
		_, noisyWrote := created.Load("proj-noisy")
		_, quietWrote := created.Load("proj-quiet")
		assert.False(t, noisyWrote, "the project over its limit wrote nothing")
		assert.True(t, quietWrote)
	})

	t.Run("SEC-081 a flood from one project does not slow or refuse another under concurrency", func(t *testing.T) {
		t.Parallel()

		ms := &APIStoreMock{
			CreateEnvironmentFunc: func(context.Context, store.ProjectScope, *domain.Environment) error { return nil },
		}
		limit := &secProjectLimit{over: map[string]bool{"proj-noisy": true}}
		srv := newResourceLimitServer(t, ms, limit)

		var quietRefused atomic.Int32
		var wg sync.WaitGroup
		for i := range 200 {
			project := "proj-noisy"
			if i%10 == 0 {
				project = "proj-quiet"
			}
			wg.Go(func() {
				w := httptest.NewRecorder()
				body := fmt.Sprintf(`{"project_id":%q,"name":"S","slug":"s"}`, project)
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/", body, project))
				if project == "proj-quiet" && w.Code >= 300 {
					quietRefused.Add(1)
				}
			})
		}
		wg.Wait()
		assert.Zero(t, quietRefused.Load())
	})
}

// TestSecurityBackpressure shows the API sheds load when its database pool is
// saturated, and that probes still answer.
func TestSecurityBackpressure(t *testing.T) {
	t.Parallel()

	t.Run("SEC-077 a saturated database pool sheds requests with 429 and keeps the probes up", func(t *testing.T) {
		t.Parallel()

		srv := NewServer(ServerDeps{
			Config:      &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500},
			Store:       &APIStoreMock{},
			Queue:       &mockQueue{},
			PoolStatter: newMockPoolStatter(24, 25),
		})
		closeOnCleanup(t, srv)

		for range 50 {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/jobs", ""))
			assert.Equal(t, http.StatusTooManyRequests, w.Code)
			assert.Equal(t, "1", w.Header().Get("Retry-After"))
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil))
		assert.Equal(t, http.StatusOK, w.Code, "the liveness probe is exempt from shedding")
	})

	t.Run("SEC-077 a pool with headroom admits requests", func(t *testing.T) {
		t.Parallel()

		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500},
			Store: &APIStoreMock{ListJobsFunc: func(context.Context, store.TenantScope, int, *domain.PageCursor) ([]domain.Job, error) {
				return nil, nil
			}},
			Queue:       &mockQueue{},
			PoolStatter: newMockPoolStatter(2, 25),
		})
		closeOnCleanup(t, srv)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/jobs", "", "proj-1"))
		assert.NotEqual(t, http.StatusTooManyRequests, w.Code)
	})
}
