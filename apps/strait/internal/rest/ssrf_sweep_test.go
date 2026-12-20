package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
	"strait/internal/workflows"
)

// ssrfSweepUnsafeURLs is the set every customer-URL field must refuse. Hosts
// that resolve are named in the package DNS stub (main_test.go).
var ssrfSweepUnsafeURLs = []struct{ name, url string }{
	{"cloud metadata address", "http://169.254.169.254/latest/meta-data/"},
	{"loopback", "http://127.0.0.1:8080/hook"},
	{"loopback ipv6", "http://[::1]/hook"},
	{"private 10/8", "http://10.0.0.5/hook"},
	{"private 192.168/16", "http://192.168.1.1/hook"},
	{"carrier-grade nat", "http://100.64.0.1/hook"},
	{"localhost", "http://localhost/hook"},
	{"octal loopback", "http://0177.0.0.1/hook"},
	{"hex loopback", "http://0x7f.0.0.1/hook"},
	{"ipv4-mapped metadata", "http://[::ffff:169.254.169.254]/hook"},
	{"name resolving to a private address", "https://internal.example.com/hook"},
	{"name resolving to loopback", "https://loopback.example.com/hook"},
	{"name with a public and a private answer", "https://sneaky.example.com/hook"},
	{"file scheme", "file:///etc/passwd"},
	{"gopher scheme", "gopher://127.0.0.1:6379/_PING"},
}

const ssrfSweepSafeURL = "https://hooks.example.com/ingest"

// ssrfSweepRouteSkip lists routes whose URL field is not an outbound target.
var ssrfSweepRouteSkip = map[string]string{}

func newSSRFSweepServer(t *testing.T, mutate func(*config.Config)) (*Server, *secSweepStore) {
	t.Helper()
	st := newSecSweepStore()
	st.ownerOf = func(string) string { return secSweepCaller }
	st.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
		j := testEnabledJob(id)
		j.ProjectID = secSweepCaller
		return j, nil
	}
	st.GetProjectFunc = func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
		return &domain.Project{ID: scope.ProjectID()}, nil
	}
	cfg := &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey}
	if mutate != nil {
		mutate(cfg)
	}
	srv := NewServer(ServerDeps{
		Config: cfg, Store: st.APIStoreMock, Queue: &mockQueue{}, PubSub: &mockPublisher{},
		Workflows: newSweepWorkflows(t, cfg),
	})
	closeOnCleanup(t, srv)
	return srv, st
}

// newSweepWorkflows is the workflows module with the SSRF guard production gives it, so a sweep reaches the
// checks of the workflow routes instead of their 503. Its store has no database: a request the module does not
// refuse before it writes fails with a 500, which every sweep counts as a finding.
func newSweepWorkflows(t *testing.T, cfg *config.Config) *workflows.Service {
	t.Helper()
	service, err := workflows.New(workflows.Config{
		Store:    store.New(nil),
		CheckURL: httputil.AllowPrivate(cfg.AllowPrivateEndpoints).Validate,
	})
	require.NoError(t, err)
	return service
}

// ssrfSweepPath is the path of a route in the caller's own project, so that a request gets to the check of its URL.
func ssrfSweepPath(route string) string {
	path, _ := secSweepPath(route)
	return strings.ReplaceAll(path, secSweepOwner, secSweepCaller)
}

// ssrfSweepServe serves req with a one second deadline. A route that calls the
// URL it accepted would otherwise wait for its client timeout on an address
// nothing answers.
func ssrfSweepServe(srv *Server, req *http.Request) *httptest.ResponseRecorder {
	ctx, cancel := context.WithTimeout(req.Context(), time.Second)
	defer cancel()
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req.WithContext(ctx))
	return w
}

// ssrfSweepRefused asserts the request was refused for its URL and changed
// nothing.
func ssrfSweepRefused(t *testing.T, what string, st *secSweepStore, start int, w *httptest.ResponseRecorder) {
	t.Helper()
	// A bulk answer is 200 with the refusal as the error of its item.
	var bulk struct {
		Results []struct {
			Error *BulkItemError `json:"error"`
		} `json:"results"`
	}
	if w.Code == http.StatusOK && json.Unmarshal(w.Body.Bytes(), &bulk) == nil && len(bulk.Results) > 0 {
		for _, item := range bulk.Results {
			assert.NotNil(t, item.Error, "%s: %s", what, w.Body.String())
		}
	} else {
		assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, w.Code, "%s: %s", what, w.Body.String())
	}
	for _, c := range st.mutationsSince(start) {
		if c.Method == "AppendAuditEvents" {
			continue
		}
		assert.Failf(t, "unsafe URL stored", "%s: %s ran for an unsafe URL", what, c.Method)
	}
}

func TestSecurityOutboundURLFields(t *testing.T) {
	t.Parallel()

	t.Run("SEC-026 every URL field of every create and update body refuses unsafe targets", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, nil)
		bodies := newSecSweepBodies(t, srv)
		bodies.projectValue = secSweepCaller

		fields := 0
		seen := map[string]bool{}
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				continue
			}
			for _, field := range bodies.urlFields(rt.Method, rt.Route) {
				name := secSweepName(rt) + " " + strings.Join(field, ".")
				if reason, ok := ssrfSweepRouteSkip[name]; ok {
					t.Logf("skipped %s: %s", name, reason)
					continue
				}
				fields++
				seen[strings.Join(field, ".")] = true
				path := ssrfSweepPath(rt.Route)
				for _, attack := range ssrfSweepUnsafeURLs {
					start := st.callCount()
					w := ssrfSweepServe(srv, secSweepRequest(rt.Method, path, secSweepCaller, bodies.forcedBody(rt.Method, rt.Route, field, attack.url)))
					ssrfSweepRefused(t, name+" with "+attack.name, st, start, w)
				}

				w := ssrfSweepServe(srv, secSweepRequest(rt.Method, path, secSweepCaller, bodies.forcedBody(rt.Method, rt.Route, field, ssrfSweepSafeURL)))
				for _, marker := range []string{"ssrf", "private or internal", "url rejected", "must not point"} {
					assert.NotContains(t, strings.ToLower(w.Body.String()), marker, "%s refused a public URL for its URL", name)
				}
			}
		}
		assert.GreaterOrEqual(t, fields, 10, "the sweep must find the URL fields of the API: %v", seen)
		for _, want := range []string{"endpoint_url", "fallback_endpoint_url", "webhook_url", "url", "rotation_webhook_url"} {
			assert.True(t, seen[want], "the sweep must reach a %s field", want)
		}
	})

	t.Run("SEC-024 the job endpoint routes refuse unsafe targets on create and update", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, nil)
		for _, attack := range ssrfSweepUnsafeURLs {
			named := `"project_id":"` + secSweepCaller + `","name":"job","slug":"job",`
			for _, tc := range []struct{ method, path, more, field string }{
				{http.MethodPost, "/v2/jobs/", named, "endpoint_url"},
				{http.MethodPost, "/v2/jobs/", named, "fallback_endpoint_url"},
				{http.MethodPatch, "/v2/jobs/job-1", "", "endpoint_url"},
				{http.MethodPatch, "/v2/jobs/job-1", "", "fallback_endpoint_url"},
				{http.MethodPatch, "/v2/jobs/job-1/endpoint", "", "endpoint_url"},
				{http.MethodPatch, "/v2/jobs/job-1/endpoint", "", "fallback_endpoint_url"},
			} {
				body := `{` + tc.more + `"endpoint_url":"` + ssrfSweepSafeURL + `","` + tc.field + `":"` + attack.url + `"}`
				start := st.callCount()
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(tc.method, tc.path, body, secSweepCaller))
				ssrfSweepRefused(t, tc.method+" "+tc.path+" "+tc.field+" "+attack.name, st, start, w)
			}
		}
	})

	t.Run("SEC-024 a plain http endpoint is refused where the environment requires tls", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, func(c *config.Config) { c.EndpointRequireTLS = true })
		for _, tc := range []struct{ method, path, more string }{
			{http.MethodPost, "/v2/jobs/", `"project_id":"` + secSweepCaller + `","name":"job","slug":"job",`},
			{http.MethodPatch, "/v2/jobs/job-1", ""},
			{http.MethodPatch, "/v2/jobs/job-1/endpoint", ""},
		} {
			start := st.callCount()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(tc.method, tc.path, `{`+tc.more+`"endpoint_url":"http://hooks.example.com/ingest"}`, secSweepCaller))
			ssrfSweepRefused(t, tc.method+" "+tc.path, st, start, w)

			w = httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(tc.method, tc.path, `{`+tc.more+`"endpoint_url":"https://hooks.example.com/ingest"}`, secSweepCaller))
			assert.NotContains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, w.Code, "%s %s must accept https: %s", tc.method, tc.path, w.Body.String())
		}
	})

	t.Run("SEC-025 the log drain routes refuse unsafe targets", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, nil)
		for _, attack := range ssrfSweepUnsafeURLs {
			for _, tc := range []struct{ method, path, more string }{
				{http.MethodPost, "/v2/log-drains/", `"project_id":"` + secSweepCaller + `","drain_type":"http",`},
				{http.MethodPatch, "/v2/log-drains/drain-1", ""},
			} {
				body := `{` + tc.more + `"name":"drain","endpoint_url":"` + attack.url + `"}`
				start := st.callCount()
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(tc.method, tc.path, body, secSweepCaller))
				ssrfSweepRefused(t, tc.method+" "+tc.path+" "+attack.name, st, start, w)
			}
		}
	})

	t.Run("SEC-027 notification channel and wait notify URLs refuse unsafe targets", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, nil)
		for _, attack := range ssrfSweepUnsafeURLs {
			for _, ch := range []struct{ typ, field string }{{"slack", "webhook_url"}, {"discord", "webhook_url"}, {"webhook", "url"}} {
				body := `{"channel_type":"` + ch.typ + `","name":"n","config":{"` + ch.field + `":"` + attack.url + `"}}`
				start := st.callCount()
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels/", body, secSweepCaller))
				ssrfSweepRefused(t, "create "+ch.typ+" channel "+attack.name, st, start, w)

				start = st.callCount()
				w = httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/notification-channels/chan-1/", `{"config":{"`+ch.field+`":"`+attack.url+`"}}`, secSweepCaller))
				ssrfSweepRefused(t, "update "+ch.typ+" channel "+attack.name, st, start, w)
			}
		}
	})

	t.Run("SEC-027 the SDK wait notify URL refuses unsafe targets", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, nil)
		token := generateRunToken(t, "run-1")
		for _, attack := range ssrfSweepUnsafeURLs {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event",
				strings.NewReader(`{"event_key":"order.paid","notify_url":"`+attack.url+`"}`))
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/json")
			start := st.callCount()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			ssrfSweepRefused(t, "wait-for-event "+attack.name, st, start, w)
		}
	})

	t.Run("SEC-029 the private-target option is one process setting and no project field", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, nil)
		body := `{"project_id":"` + secSweepCaller + `","name":"job","slug":"job","endpoint_url":"http://127.0.0.1:9000/hook","allow_private_endpoints":true}`
		start := st.callCount()
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs/", body, secSweepCaller))
		ssrfSweepRefused(t, "request-level allow flag", st, start, w)
		assert.Contains(t, w.Body.String(), "allow_private_endpoints: unknown field")

		for _, typ := range []any{domain.Project{}, domain.Environment{}, domain.Job{}} {
			rt := reflect.TypeOf(typ)
			for field := range rt.Fields() {
				assert.NotContains(t, strings.ToLower(field.Name), "allowprivate", "%s must not carry a private-target switch", rt.Name())
			}
		}

		var cfg config.Config
		assert.False(t, cfg.AllowPrivateEndpoints, "the option is off unless the operator sets it")

		spec := strings.ToLower(string(srv.openAPI.public.json) + string(srv.openAPI.instance.json))
		assert.NotContains(t, spec, "allow_private", "no request or response schema may expose the option")

		on, onStore := newSSRFSweepServer(t, func(c *config.Config) { c.AllowPrivateEndpoints = true })
		onStore.GetProjectQuotaFunc = func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
			return &store.ProjectQuota{}, nil
		}
		w = httptest.NewRecorder()
		on.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs/", `{"project_id":"`+secSweepCaller+`","name":"job","slug":"job","endpoint_url":"http://127.0.0.1:9000/hook"}`, secSweepCaller))
		assert.Less(t, w.Code, 300, "with the operator option set, a private target is accepted: %s", w.Body.String())
	})
}

// TestSecurityOutboundRedirects drives the two handlers that call a customer
// URL on request. They follow redirects only through a hook that validates
// every hop with the same validator as the first, and caps the chain.
func TestSecurityOutboundRedirects(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		path string
		body string
	}{
		{"webhook test", "/v2/webhook-subscriptions/test", `{"url":"%s"}`},
		{"job endpoint verify", "/v2/jobs/job-1/endpoint/verify", `{}`},
	} {
		t.Run("SEC-021 the "+tc.name+" re-checks and caps every redirect hop", func(t *testing.T) {
			t.Parallel()

			// With the operator switch on, loopback is a permitted first hop, so
			// the hook is exercised through its hop cap: a receiver that
			// redirects to itself forever is stopped after a few requests.
			var hits atomic.Int32
			var front *httptest.Server
			front = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				http.Redirect(w, r, front.URL+"/again", http.StatusFound)
			}))
			defer front.Close()

			srv, st := newSSRFSweepServer(t, func(c *config.Config) { c.AllowPrivateEndpoints = true })
			st.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
				j := testEnabledJob(id)
				j.ProjectID = secSweepCaller
				j.EndpointURL = front.URL
				return j, nil
			}
			body := strings.Replace(tc.body, "%s", front.URL, 1)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, tc.path, body, secSweepCaller))

			assert.LessOrEqual(t, int(hits.Load()), 4, "the redirect chain must stop at the hop cap: %s", w.Body.String())
			assert.NotContains(t, w.Body.String(), `"success":true`)
		})
	}

	t.Run("SEC-023 the webhook test route refuses an internal receiver by default", func(t *testing.T) {
		t.Parallel()

		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		api, _ := newSSRFSweepServer(t, nil)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/webhook-subscriptions/test", `{"url":"`+srv.URL+`"}`, secSweepCaller))

		assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, w.Code, w.Body.String())
		assert.EqualValues(t, 0, hits.Load(), "the receiver must see no request")
	})
}
