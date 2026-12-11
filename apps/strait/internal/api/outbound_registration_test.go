//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

// outboundRegistrations is a valid request for every kind of URL a project hands
// Strait to call. %s is the URL.
func outboundRegistrations() []struct{ name, method, path, body string } {
	project := `"project_id":"` + secSweepCaller + `"`
	return []struct{ name, method, path, body string }{
		{"job endpoint_url", http.MethodPost, "/v1/jobs/", `{` + project + `,"name":"job","slug":"job","endpoint_url":"%s"}`},
		{"job fallback_endpoint_url", http.MethodPost, "/v1/jobs/", `{` + project + `,"name":"job","slug":"job","endpoint_url":"` + ssrfSweepSafeURL + `","fallback_endpoint_url":"%s"}`},
		{"job update endpoint_url", http.MethodPatch, "/v1/jobs/job-1", `{"endpoint_url":"%s"}`},
		{"job endpoint rotation", http.MethodPost, "/v1/jobs/job-1/endpoint", `{"endpoint_url":"%s"}`},
		{"environment ENDPOINT_URL", http.MethodPost, "/v1/environments", `{` + project + `,"name":"e","slug":"e","variables":{"ENDPOINT_URL":"%s"}}`},
		{"webhook test url", http.MethodPost, "/v1/webhooks/test", `{"url":"%s"}`},
		{"webhook subscription", http.MethodPost, "/v1/webhooks/subscriptions", `{` + project + `,"webhook_url":"%s","event_types":["run.completed"]}`},
		{"log drain", http.MethodPost, "/v1/log-drains", `{` + project + `,"name":"d","drain_type":"http","endpoint_url":"%s","auth_type":"none"}`},
		{"slack channel", http.MethodPost, "/v1/notification-channels", `{` + project + `,"channel_type":"slack","name":"n","config":{"webhook_url":"%s"}}`},
		{"discord channel", http.MethodPost, "/v1/notification-channels", `{` + project + `,"channel_type":"discord","name":"n","config":{"webhook_url":"%s"}}`},
		{"webhook channel", http.MethodPost, "/v1/notification-channels", `{` + project + `,"channel_type":"webhook","name":"n","config":{"url":"%s"}}`},
		{"workflow step event_notify_url", http.MethodPost, "/v1/workflows", `{` + project + `,"name":"w","slug":"w","steps":[{"step_ref":"s","step_type":"wait_for_event","event_key":"k","event_notify_url":"%s"}]}`},
		{"api key rotation_webhook_url", http.MethodPost, "/v1/api-keys", `{` + project + `,"name":"k","scopes":["jobs:read"],"expires_in_days":30,"rotation_interval_days":30,"rotation_webhook_url":"%s"}`},
	}
}

func switchName(open bool) string {
	if open {
		return "with private endpoints allowed"
	}
	return "without the switch"
}

// Every registration is judged by the one guard of the deployment, so a URL the
// guard refuses at send is never stored.
//
//nolint:paralleltest,tparallel // The subtests read one call log of a shared store, in order.
func TestOutboundRegistrationAsksTheDeploymentGuard(t *testing.T) {
	t.Parallel()

	for _, open := range []bool{false, true} {
		srv, st := newSSRFSweepServer(t, func(c *config.Config) { c.AllowPrivateEndpoints = open })
		st.GetWorkflowPolicyByProjectFunc = func(context.Context, string) (*domain.WorkflowPolicy, error) {
			return nil, nil
		}
		for _, reg := range outboundRegistrations() {
			send := func(rawURL string) *httptest.ResponseRecorder {
				// An accepted webhook test calls the URL, which answers nothing here.
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				w := httptest.NewRecorder()
				body := strings.Replace(reg.body, "%s", rawURL, 1)
				srv.ServeHTTP(w, secSweepRequest(reg.method, reg.path, secSweepCaller, body).WithContext(ctx))
				return w
			}
			control := send(ssrfSweepSafeURL)
			require.NotContains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, control.Code,
				"%s: the request must be valid apart from its URL: %s", reg.name, control.Body.String())

			judged := func(t *testing.T, rawURL string, refused bool) {
				t.Helper()
				start := st.callCount()
				w := send(rawURL)
				if refused {
					ssrfSweepRefused(t, rawURL, st, start, w)
					return
				}
				// The webhook test route dials the URL, so its answer depends on the
				// network the test runs in; accepted means only that the URL was not
				// refused as a request error.
				assert.NotContains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, w.Code,
					"%s was refused: %s", rawURL, w.Body.String())
			}

			t.Run("REST-260 "+reg.name+" refuses a non standard IPv4 form "+switchName(open), func(t *testing.T) {
				for _, host := range []string{"2130706433", "0177.0.0.1", "127.1", "0x7f.0.0.1", "0x7f000001"} {
					judged(t, "https://"+host+"/x", true)
				}
			})
			t.Run("REST-261 "+reg.name+" takes a private address only "+switchName(open), func(t *testing.T) {
				judged(t, "https://10.0.0.1/x", !open)
			})
			t.Run("REST-262 "+reg.name+" takes a name that does not resolve yet only "+switchName(open), func(t *testing.T) {
				judged(t, "https://"+unresolvedTestHost+"/x", !open)
			})
		}
	}

	t.Run("REST-260 every URL field of every body refuses a non standard IPv4 form with private endpoints allowed", func(t *testing.T) {
		srv, st := newSSRFSweepServer(t, func(c *config.Config) { c.AllowPrivateEndpoints = true })
		bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
		bodies.projectValue = secSweepCaller
		fields := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				continue
			}
			for _, field := range bodies.urlFields(rt.Method, rt.Route) {
				fields++
				path, _ := secSweepPath(rt.Route)
				start := st.callCount()
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepCaller, bodies.forcedBody(rt.Method, rt.Route, field, "https://2130706433/x")))
				ssrfSweepRefused(t, secSweepName(rt)+" "+strings.Join(field, "."), st, start, w)
			}
		}
		assert.GreaterOrEqual(t, fields, 10, "the sweep must find the URL fields of the API")
	})
}
