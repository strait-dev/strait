package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/httputil"
)

// metadataURLs is what no URL field takes, whatever the deployment allows. The
// name is answered by the package DNS stub (main_test.go).
var metadataURLs = []struct{ name, url string }{
	{"instance metadata", "https://169.254.169.254/latest/meta-data/"},
	{"ECS task credentials", "https://169.254.170.2/v2/credentials"},
	{"link-local", "https://169.254.10.10/hook"},
	{"IPv6 instance metadata", "https://[fd00:ec2::254]/latest/meta-data/"},
	{"NAT64 form", "https://[64:ff9b::a9fe:a9fe]/hook"},
	{"Alibaba metadata", "https://100.100.100.200/latest/meta-data/"},
	{"metadata name", "https://metadata.google.internal/computeMetadata/v1/"},
	{"name resolving to metadata", "https://imds.example.com/hook"},
}

func TestSEC091_URLFieldsRefuseMetadataWithPrivateEndpointsAllowed(t *testing.T) {
	t.Parallel()

	allowPrivate := func(c *config.Config) { c.AllowPrivateEndpoints = true }

	t.Run("SEC-091 every URL field of every create and update body", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, allowPrivate)
		bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
		bodies.projectValue = secSweepCaller

		fields := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				continue
			}
			for _, field := range bodies.urlFields(rt.Method, rt.Route) {
				fields++
				name := secSweepName(rt) + " " + strings.Join(field, ".")
				path, _ := secSweepPath(rt.Route)
				for _, attack := range metadataURLs {
					start := st.callCount()
					w := httptest.NewRecorder()
					srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepCaller, bodies.forcedBody(rt.Method, rt.Route, field, attack.url)))
					ssrfSweepRefused(t, name+" with "+attack.name, st, start, w)
				}

				w := ssrfSweepServe(srv, secSweepRequest(rt.Method, path, secSweepCaller, bodies.forcedBody(rt.Method, rt.Route, field, "https://10.0.0.5/hook")))
				for _, marker := range []string{"ssrf", "private or internal", "url rejected", "must not point"} {
					assert.NotContains(t, strings.ToLower(w.Body.String()), marker, "%s refused a private URL with the switch on", name)
				}
			}
		}
		assert.GreaterOrEqual(t, fields, 10, "the sweep must find the URL fields of the API")
	})

	t.Run("SEC-091 notification channels", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, allowPrivate)
		for _, attack := range metadataURLs {
			for _, ch := range []struct{ typ, field string }{{"slack", "webhook_url"}, {"discord", "webhook_url"}, {"webhook", "url"}} {
				body := `{"channel_type":"` + ch.typ + `","name":"n","config":{"` + ch.field + `":"` + attack.url + `"}}`
				start := st.callCount()
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/notification-channels/", body, secSweepCaller))
				ssrfSweepRefused(t, "create "+ch.typ+" channel "+attack.name, st, start, w)

				start = st.callCount()
				w = httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/notification-channels/chan-1/", `{"config":{"`+ch.field+`":"`+attack.url+`"}}`, secSweepCaller))
				ssrfSweepRefused(t, "update "+ch.typ+" channel "+attack.name, st, start, w)
			}
		}
	})

	t.Run("SEC-091 log drains and the SDK wait notify URL", func(t *testing.T) {
		t.Parallel()

		srv, st := newSSRFSweepServer(t, allowPrivate)
		token := generateRunToken(t, "run-1")
		for _, attack := range metadataURLs {
			body := `{"project_id":"` + secSweepCaller + `","name":"drain","drain_type":"http","endpoint_url":"` + attack.url + `"}`
			start := st.callCount()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/log-drains/", body, secSweepCaller))
			ssrfSweepRefused(t, "log drain "+attack.name, st, start, w)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/run-1/wait-for-event",
				strings.NewReader(`{"event_key":"order.paid","notify_url":"`+attack.url+`"}`))
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/json")
			start = st.callCount()
			w = httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			ssrfSweepRefused(t, "wait-for-event "+attack.name, st, start, w)
		}
	})

	t.Run("SEC-091 a log drain list that names metadata destinations", func(t *testing.T) {
		t.Parallel()

		srv, ms := newDrainAllowlistServer(t, "169.254.0.0/16", "192.0.0.0/24", "fd00::/8", "100.64.0.0/10",
			"imds.example.com", "metadata.google.internal")
		for _, endpoint := range []string{
			"http://169.254.169.254/", "http://192.0.0.192/", "http://[fd00:a9fe:a9fe::1]/", "http://[fd00:42::42]/",
			"http://100.100.100.200/", "http://imds.example.com/", "http://metadata.google.internal/",
		} {
			w := postLogDrain(t, srv, endpoint)
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", endpoint, w.Body.String())
		}
		assert.Empty(t, ms.CreateLogDrainCalls())
	})
}

// The signing key client allows private addresses, because its URL is operator
// configuration. It reaches no metadata address either.
func TestSEC092_SigningKeyClientNeverReachesMetadata(t *testing.T) {
	t.Parallel()

	t.Run("SEC-092 the signing key fetch is refused at the dial", func(t *testing.T) {
		t.Parallel()

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://imds.example.com/jwks.json", http.NoBody)
		require.NoError(t, err)

		resp, err := newKeySetClient().Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}

		require.Error(t, err)
		assert.Contains(t, httputil.SanitizeHTTPClientError(err), "ssrf: blocked metadata or link-local address")
	})
}
