package publicidtest

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"regexp"
	"strings"

	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// Customer lets a test that knows the rows of the database call the API as a customer does. The UUIDs that the test
// names in a path, a query or a body reach next with their prefix, and the ids of an answer reach the test as UUIDs.
// Every id crosses the API in its public form, so the API is free to refuse a bare UUID.
func Customer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&storedWriter{ResponseWriter: w}, Request(r))
	})
}

// segmentKinds is what the id after a segment of a path names.
var segmentKinds = map[string]domain.IDPrefix{
	"api-keys": domain.IDPrefixAPIKey, "approval-routes": domain.IDPrefixApprovalRoute, "approvals": domain.IDPrefixApproval,
	"audit-dead-letters": domain.IDPrefixAuditDeadLetter, "audit-events": domain.IDPrefixRecordEntry,
	"bulk-triggers": domain.IDPrefixBatchOperation, "cost-budgets": domain.IDPrefixCostBudget, "cost-holds": domain.IDPrefixRun,
	"dead-letters": domain.IDPrefixRun, "dependencies": domain.IDPrefixJobDependency, "deployments": domain.IDPrefixDeployment,
	"environments": domain.IDPrefixEnvironment, "event-sources": domain.IDPrefixEventSource, "event-triggers": domain.IDPrefixEventTrigger,
	"events": domain.IDPrefixInboundEvent, "job-groups": domain.IDPrefixJobGroup, "jobs": domain.IDPrefixJob,
	"log-drains": domain.IDPrefixLogDrain, "notification-channels": domain.IDPrefixNotificationChannel,
	"oidc-mappings": domain.IDPrefixOIDCClaimMapping, "pipeline-dead-letters": domain.IDPrefixPipelineDeadLetter,
	"pipeline-simulations": domain.IDPrefixPipelineSimulation, "pipelines": domain.IDPrefixPipeline, "projects": domain.IDPrefixProject,
	"resource-policies": domain.IDPrefixResourceGrant, "roles": domain.IDPrefixRole, "runs": domain.IDPrefixRun,
	"schedules": domain.IDPrefixSchedule, "simulations": domain.IDPrefixPipelineSimulation, "secrets": domain.IDPrefixSecret, "support-grants": domain.IDPrefixSupportGrant,
	"tag-policies": domain.IDPrefixTagPolicy, "url-reviews": domain.IDPrefixWebhookURLReview, "values": domain.IDPrefixRunValue,
	"waits": domain.IDPrefixRunWait, "webhook-deliveries": domain.IDPrefixWebhookDelivery,
	"webhook-subscriptions": domain.IDPrefixWebhookSubscription, "workflows": domain.IDPrefixWorkflow,
}

// versionKinds is what the id after "versions" names, by the kind of thing that has the versions.
var versionKinds = map[string]domain.IDPrefix{
	"jobs": domain.IDPrefixJobVersion, "pipelines": domain.IDPrefixPipelineVersion, "workflows": domain.IDPrefixWorkflowVersion,
}

// fieldKinds is what the ids in a field of a query or a body name, by the name of the field without "_id" or "_ids".
var fieldKinds = map[string]domain.IDPrefix{
	"approval": domain.IDPrefixApproval, "batch": domain.IDPrefixBatchOperation, "channel": domain.IDPrefixNotificationChannel,
	"compensation_job": domain.IDPrefixJob, "depends_on_job": domain.IDPrefixJob, "environment": domain.IDPrefixEnvironment,
	"event_source": domain.IDPrefixEventSource, "from_version": domain.IDPrefixPipelineVersion, "job": domain.IDPrefixJob,
	"job_group": domain.IDPrefixJobGroup, "job_run": domain.IDPrefixRun, "parent": domain.IDPrefixEnvironment,
	"parent_role": domain.IDPrefixRole, "parent_run": domain.IDPrefixRun, "pipeline": domain.IDPrefixPipeline,
	"project": domain.IDPrefixProject, "role": domain.IDPrefixRole, "route": domain.IDPrefixApprovalRoute, "run": domain.IDPrefixRun,
	"schedule": domain.IDPrefixSchedule, "sub_pipeline": domain.IDPrefixPipeline, "subscription": domain.IDPrefixWebhookSubscription,
	"to_version": domain.IDPrefixPipelineVersion, "undo_job": domain.IDPrefixJob, "with_run": domain.IDPrefixRun, "workflow": domain.IDPrefixWorkflow,
}

// besideKinds is the fields whose kind of thing another field names. A target that no field describes is a job.
var besideKinds = map[string]*regexp.Regexp{
	"target":   regexp.MustCompile(`"?(?:target_type|kind)"?\s*[:=]\s*"?(job|pipeline|workflow)\b`),
	"resource": regexp.MustCompile(`"?resource_type"?\s*[:=]\s*"?(job|pipeline|workflow|run|environment|schedule|project)\b`),
	"scope":    regexp.MustCompile(`"?scope"?\s*[:=]\s*"?(job|project)\b`),
}

var (
	// targetObject is the job, pipeline or workflow that a body names by its kind and id.
	targetObject = regexp.MustCompile(`"target"\s*:\s*\{[^{}]*\}`)
	targetKind   = regexp.MustCompile(`"kind"\s*:\s*"(job|pipeline|workflow)"`)

	bodyField  = regexp.MustCompile(`"([a-z_]+?)_ids?"\s*:\s*(?:"[^"]*"|\[[^\]]*\])`)
	queryField = regexp.MustCompile(`\b([a-z_]+?)_ids?=[^&]*`)
	publicText = regexp.MustCompile(`\b[a-z]{2,8}_[0-9a-hjkmnp-tv-z]{26}\b`)
)

// Request is r with the prefix of its kind on every UUID that its path, query, body and project header name.
func Request(r *http.Request) *http.Request {
	// A test that also calls handlers without a router may have put the parameters of the path on the request.
	r = r.Clone(context.WithValue(r.Context(), chi.RouteCtxKey, (*chi.Context)(nil)))
	r.URL.Path = publicPath(r.URL.Path)
	r.URL.RawPath = publicPath(r.URL.RawPath)
	r.URL.RawQuery = publicFields(queryField, r.URL.RawQuery)
	if project := r.Header.Get("X-Project-Id"); project != "" {
		r.Header.Set("X-Project-Id", publicid.Encode(domain.IDPrefixProject, project))
	}
	if r.Body == nil || r.Body == http.NoBody {
		return r
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		panic(err)
	}
	body := []byte(publicTargets(publicFields(bodyField, string(raw))))
	r.Body = io.NopCloser(bytes.NewReader(body))
	if r.ContentLength >= 0 {
		r.ContentLength = int64(len(body))
	}
	return r
}

func publicPath(path string) string {
	parts := strings.Split(path, "/")
	for i := 1; i < len(parts); i++ {
		kind := segmentKinds[parts[i-1]]
		if parts[i-1] == "versions" && i > 2 {
			kind = versionKinds[parts[i-3]]
		}
		if kind != "" {
			parts[i] = publicid.Encode(kind, parts[i])
		}
	}
	return strings.Join(parts, "/")
}

func publicFields(fields *regexp.Regexp, text string) string {
	return fields.ReplaceAllStringFunc(text, func(field string) string {
		name := fields.FindStringSubmatch(field)[1]
		kind := fieldKinds[name]
		if beside, ok := besideKinds[name]; ok {
			if match := beside.FindStringSubmatch(text); match != nil {
				kind = fieldKinds[match[1]]
			} else if name == "target" {
				kind = domain.IDPrefixJob
			}
		}
		if kind == "" {
			return field
		}
		return uuidText.ReplaceAllStringFunc(field, func(id string) string { return publicid.Encode(kind, id) })
	})
}

func publicTargets(body string) string {
	return targetObject.ReplaceAllStringFunc(body, func(target string) string {
		kind := targetKind.FindStringSubmatch(target)
		if kind == nil {
			return target
		}
		return uuidText.ReplaceAllStringFunc(target, func(id string) string { return publicid.Encode(fieldKinds[kind[1]], id) })
	})
}

// Stored returns an answer with a UUID in place of every public id.
func Stored(answer []byte) []byte {
	return publicText.ReplaceAllFunc(answer, func(id []byte) []byte { return []byte(publicid.UUID(string(id))) })
}

// storedWriter turns the public ids of an answer into UUIDs.
type storedWriter struct{ http.ResponseWriter }

func (w *storedWriter) WriteHeader(status int) {
	w.Header().Del("Content-Length")
	w.ResponseWriter.WriteHeader(status)
}

func (w *storedWriter) Write(text []byte) (int, error) {
	if _, err := w.ResponseWriter.Write(Stored(text)); err != nil {
		return 0, err
	}
	return len(text), nil
}

func (w *storedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *storedWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Transport is Customer for a test that calls a server over HTTP.
type Transport struct {
	// Next sends the request. The zero value is http.DefaultTransport.
	Next http.RoundTripper
}

// RoundTrip sends r with public ids, and returns a JSON answer with the stored ones. An answer of another type, as a
// stream, is returned as it is.
func (t Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	next := t.Next
	if next == nil {
		next = http.DefaultTransport //nolint:forbidigo // a test calls its own server, which the SSRF guard would refuse
	}
	resp, err := next.RoundTrip(Request(r))
	if err != nil || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		return resp, err
	}
	answer, err := io.ReadAll(resp.Body)
	if closeErr := resp.Body.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	answer = Stored(answer)
	resp.Body, resp.ContentLength = io.NopCloser(bytes.NewReader(answer)), int64(len(answer))
	return resp, nil
}
