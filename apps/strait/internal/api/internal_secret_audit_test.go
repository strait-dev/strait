package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// auditCapture is a tiny recorder for audit events produced via the API
// store mock. Tests use it to assert the bypass-specific audit row was
// emitted with the expected metadata.
type auditCapture struct {
	mu     sync.Mutex
	events []*domain.AuditEvent
}

func (c *auditCapture) record(_ context.Context, ev *domain.AuditEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	clone := *ev
	c.events = append(c.events, &clone)
	return nil
}

func (c *auditCapture) findByAction(action string) []*domain.AuditEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*domain.AuditEvent, 0)
	for _, ev := range c.events {
		if ev.Action == action {
			out = append(out, ev)
		}
	}
	return out
}

// eventuallyByAction waits for exactly n events of the given action. Bypass
// audits are now emitted asynchronously (durable: retries + dead-letter), so
// tests poll rather than read synchronously.
func (c *auditCapture) eventuallyByAction(t *testing.T, action string, n int) []*domain.AuditEvent {
	t.Helper()
	var out []*domain.AuditEvent
	require.Eventually(t, func() bool {
		out = c.findByAction(action)
		return len(out) == n
	}, 2*time.Second, 5*time.Millisecond)
	return out
}

func detailString(t *testing.T, ev *domain.AuditEvent, key string) string {
	t.Helper()
	var details map[string]any
	require.NoError(t, json.Unmarshal(ev.Details,
		&details))

	v, _ := details[key].(string)
	return v
}

func requireBypassAudit(t *testing.T, audit *auditCapture, gate, handler, resourceType, resourceID string) {
	t.Helper()
	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)

	ev := bypass[0]
	assert.Equal(
		t, gate, detailString(t, ev,
			"gate"))
	assert.Equal(
		t, handler, detailString(t, ev,
			"handler"))
	assert.Equal(
		t, resourceType,
		ev.ResourceType,
	)
	assert.Equal(
		t, resourceID, ev.
			ResourceID)
	assert.Equal(
		t, "proj-1", ev.ProjectID)
	assert.NotEmpty(t, detailString(t, ev,
		"caller"))
}

// jobInOneProject answers the lookup a batch handler makes to learn each job's
// project when the caller names none.
func jobInOneProject(_ context.Context, id string) (*domain.Job, error) {
	return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
}

// TestBatchEnableJobs_InternalSecretBypass_EmitsAudit walks the documented
// bypass: an internal-secret-authenticated caller with no project context
// hits the batch-enable handler. The handler is allowed through, but the
// bypass-audit row must be recorded so the leak leaves a forensic trail.
func TestBatchEnableJobs_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetJobFunc: jobInOneProject,
		BatchUpdateJobsEnabledFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ bool) (int64, error) {
			return int64(len(ids)), nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	body := `{"ids":["job-1","job-2"]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/batch-enable", body))
	require.Equal(t, http.StatusOK,
		w.Code)

	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)

	ev := bypass[0]
	assert.Equal(
		t, "batch_enable_jobs.project_match",

		detailString(t, ev, "gate"))
	assert.Equal(
		t, "handleBatchEnableJobs",
		detailString(t, ev, "handler"))
	assert.NotEmpty(t, detailString(t, ev,
		"caller"))
}

// TestBatchDisableJobs_InternalSecretBypass_EmitsAudit mirrors the enable
// counterpart for the disable path.
func TestBatchDisableJobs_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetJobFunc: jobInOneProject,
		BatchUpdateJobsEnabledFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ bool) (int64, error) {
			return int64(len(ids)), nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	body := `{"ids":["job-1"]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/batch-disable", body))
	require.Equal(t, http.StatusOK,
		w.Code)

	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)
	assert.Equal(
		t, "batch_disable_jobs.project_match",

		detailString(t, bypass[0], "gate"))
}

// TestBatchEnableJobs_ProjectScopedCaller_NoBypassAudit confirms a normal
// API-key caller that includes a project context does NOT emit the bypass
// audit row: the bypass event must fire only on the internal-secret path.
func TestBatchEnableJobs_ProjectScopedCaller_NoBypassAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetJobFunc: jobInOneProject,
		BatchUpdateJobsEnabledFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ bool) (int64, error) {
			return int64(len(ids)), nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	body := `{"ids":["job-1"]}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/batch-enable", body, "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	if got := audit.findByAction(domain.AuditActionInternalSecretBypass); len(got) != 0 {
		assert.Failf(t, "test failure",

			"project-scoped caller must not produce bypass audit; got %d", len(got))
	}
}

func TestCreateJob_InternalSecretAudit_UsesRequestProject(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		CreateJobFunc: func(_ context.Context, job *domain.Job) error {
			job.ID = "job-created"
			job.CreatedAt = time.Now()
			job.UpdatedAt = time.Now()
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"project_id":"proj-1","name":"Created","slug":"created","endpoint_url":"https://example.com/hook"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/", body))
	require.Equal(t, http.StatusCreated, w.Code)

	created := audit.findByAction(domain.AuditActionJobCreated)
	require.Len(t, created, 1)
	assert.Equal(t, "proj-1", created[0].ProjectID)
	assert.Equal(t, "job-created", created[0].ResourceID)
}

// TestGetEventTrigger_InternalSecretBypass_EmitsAudit covers the read path.
func TestGetEventTrigger_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	trigger := &domain.EventTrigger{
		ID: "trig-2", ProjectID: "proj-1", EventKey: "evt.read",
		Status: domain.EventTriggerStatusWaiting, SourceType: "manual",
	}
	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return trigger, nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/events/evt-read", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)
	assert.Equal(
		t, "handleGetEventTrigger",
		detailString(t, bypass[0], "handler"))
	assert.Equal(
		t, trigger.ProjectID, bypass[0].ProjectID)
}

// TestCancelEventTrigger_InternalSecretBypass_EmitsAudit covers the
// cancel path.
func TestCancelEventTrigger_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	trigger := &domain.EventTrigger{
		ID: "trig-3", ProjectID: "proj-1", EventKey: "evt.cancel",
		Status: domain.EventTriggerStatusWaiting, SourceType: "manual",
	}
	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return trigger, nil
		},
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _, _, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/events/evt-cancel", ""))

	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)
	assert.Equal(
		t, "cancel_event_trigger.project_match",

		detailString(t, bypass[0], "gate"))
	assert.Equal(
		t, trigger.ProjectID, bypass[0].ProjectID)
}

func TestTriggerJob_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60}, nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	ms.AreJobDependenciesSatisfiedFunc = func(_ context.Context, _ *domain.JobRun) (bool, error) { return true, nil }
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger", `{}`))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	requireBypassAudit(t, audit, "trigger_job.project_match", "handleTriggerJob", "job", "job-123")
	var triggered []*domain.AuditEvent
	require.Eventually(t, func() bool {
		triggered = audit.findByAction(domain.AuditActionJobTriggered)
		return len(triggered) == 1
	}, time.Second, 10*time.Millisecond)
	require.Len(t, triggered, 1)
	assert.Equal(t, "proj-1", triggered[0].ProjectID)
	assert.Equal(t, "job-123", triggered[0].ResourceID)
}

func TestSetJobEndpoint_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	job := &domain.Job{
		ID:          "job-endpoint",
		ProjectID:   "proj-1",
		EndpointURL: "https://example.com/hook",
	}
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, _ string) (*domain.Job, error) {
			return job, nil
		},
		UpdateJobEndpointFunc: func(context.Context, store.TenantScope, string, string, string, string) error {
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	_, err := srv.handleSetJobEndpoint(ctx, &SetJobEndpointInput{
		JobID: job.ID,
		Body:  SetJobEndpointRequest{EndpointURL: job.EndpointURL},
	})
	require.NoError(t, err)

	requireBypassAudit(t, audit, "set_job_endpoint.project_match", "handleSetJobEndpoint", "job", job.ID)
}

func TestVerifyJobEndpoint_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	job := &domain.Job{ID: "job-verify", ProjectID: "proj-1"}
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, _ string) (*domain.Job, error) {
			return job, nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	if _, err := srv.handleVerifyJobEndpoint(ctx, &VerifyJobEndpointInput{JobID: job.ID}); err == nil {
		require.Fail(t,

			"expected missing endpoint error")
	}
	requireBypassAudit(t, audit, "verify_job_endpoint.project_match", "handleVerifyJobEndpoint", "job", job.ID)
}

func TestEventTriggerStream_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	trigger := &domain.EventTrigger{
		ID:         "trig-stream",
		ProjectID:  "proj-1",
		EventKey:   "evt.stream",
		Status:     domain.EventTriggerStatusReceived,
		SourceType: "manual",
	}
	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return trigger, nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	r := authedRequest(http.MethodGet, "/v1/events/evt.stream/stream/", "")
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("eventKey", trigger.EventKey)
	ctx := context.WithValue(r.Context(), ctxInternalCallerKey, true)
	ctx = context.WithValue(ctx, chi.RouteCtxKey, routeCtx)
	r = r.WithContext(ctx)
	w := httptest.NewRecorder()
	srv.handleEventTriggerStream(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)

	requireBypassAudit(t, audit, "event_trigger_stream.project_match", "handleEventTriggerStream", "event_trigger", trigger.ID)
}

func TestStreamSSE_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	run := &domain.JobRun{ID: "run-stream", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateCompleted}
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, _ string) (*domain.JobRun, error) {
			return run, nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	r := authedRequest(http.MethodGet, "/v1/runs/run-stream/stream/", "")
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("runID", run.ID)
	ctx := context.WithValue(r.Context(), ctxInternalCallerKey, true)
	ctx = context.WithValue(ctx, chi.RouteCtxKey, routeCtx)
	r = r.WithContext(ctx)
	w := httptest.NewRecorder()
	srv.streamSSE(w, r, sseStreamOptions{channel: "run:%s", rejectIfTerminal: true})
	require.Equal(t, http.StatusGone,
		w.Code)

	requireBypassAudit(t, audit, "stream_sse.project_match", "streamSSE", "run", run.ID)
}

func TestCreateWebhookSubscription_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		CreateWebhookSubscriptionFunc: func(_ context.Context, sub *domain.WebhookSubscription) error {
			sub.ID = "sub-create"
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})

	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	_, err := srv.handleCreateWebhookSubscription(ctx, &CreateWebhookSubscriptionInput{Body: CreateWebhookSubscriptionRequest{
		ProjectID:  "proj-1",
		WebhookURL: "https://example.com/hook",
		EventTypes: []string{domain.WebhookEventRunCompleted},
	}})
	require.NoError(t, err)

	requireBypassAudit(t, audit, "create_webhook_subscription.project_match", "handleCreateWebhookSubscription", "project", "proj-1")
}

func TestDeleteWebhookSubscription_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetWebhookSubscriptionFunc: func(_ context.Context, _ string) (*domain.WebhookSubscription, error) {
			return &domain.WebhookSubscription{
				ID:         "sub-delete",
				ProjectID:  "proj-1",
				WebhookURL: "https://example.com/hook",
				EventTypes: []string{domain.WebhookEventRunFailed},
			}, nil
		},
		DeleteWebhookSubscriptionFunc: func(context.Context, store.ProjectScope, string) error { return nil },
		AppendAuditEventsFunc:         perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	if _, err := srv.handleDeleteWebhookSubscription(ctx, &DeleteWebhookSubscriptionInput{ID: "sub-delete"}); err != nil {
		require.Failf(t, "test failure",

			"handleDeleteWebhookSubscription: %v", err)
	}
	requireBypassAudit(t, audit, "delete_webhook_subscription.project_match", "handleDeleteWebhookSubscription", "webhook_subscription", "sub-delete")
}

func TestRotateWebhookSecret_InternalSecretBypass_EmitsAudit(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{
		GetWebhookSubscriptionFunc: func(_ context.Context, _ string) (*domain.WebhookSubscription, error) {
			return &domain.WebhookSubscription{ID: "sub-rotate", ProjectID: "proj-1"}, nil
		},
		RotateWebhookSecretFunc: func(context.Context, store.ProjectScope, string, string, time.Time) error { return nil },
		AppendAuditEventsFunc:   perAuditEvent(audit.record),
	}
	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})

	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	if _, err := srv.handleRotateWebhookSecret(ctx, &RotateWebhookSecretInput{ID: "sub-rotate"}); err != nil {
		require.Failf(t, "test failure",

			"handleRotateWebhookSecret: %v", err)
	}
	requireBypassAudit(t, audit, "rotate_webhook_secret.project_match", "handleRotateWebhookSecret", "webhook_subscription", "sub-rotate")
}

// TestBypassCallerLabel_NoPrincipal pins the no-actor path: with no auth
// principal in context the helper records caller="internal_secret" (the only
// non-actor outcome), never an empty field. The former "unknown" branch was
// unreachable dead code and was removed.
func TestBypassCallerLabel_NoPrincipal(t *testing.T) {
	t.Parallel()
	got := bypassCallerLabel(context.Background())
	require.Equal(t, "internal_secret", got)
}

// TestBypassCallerLabel_InternalOnly pins the normal internal-secret call:
// the marker is set but no api-key principal is attached. The label should
// be "internal_secret" so reviewers can distinguish the legitimate code
// path from the truly orphaned (caller=unknown) one.
func TestBypassCallerLabel_InternalOnly(t *testing.T) {
	t.Parallel()
	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	got := bypassCallerLabel(ctx)
	require.Equal(t, "internal_secret",
		got)
}

// TestBypassCallerLabel_PrefersActorID pins the precedence: when an actor
// id is present, that is the most specific signal and wins over the
// project-id and internal markers.
func TestBypassCallerLabel_PrefersActorID(t *testing.T) {
	t.Parallel()
	ctx := context.WithValue(context.Background(), ctxActorIDKey, "user_42")
	ctx = context.WithValue(ctx, ctxInternalCallerKey, true)
	got := bypassCallerLabel(ctx)
	require.Equal(t, "user_42", got)
}

// TestEmitInternalSecretBypassAudit_LeakedSecret_NoPrincipal walks the
// adversarial scenario from the plan: an attacker has captured the internal
// secret and is replaying it without any auth principal. The emit path must
// still record the audit row, with caller="internal_secret" so the SOC review
// can flag the orphaned bypass for investigation.
func TestEmitInternalSecretBypassAudit_LeakedSecret_NoPrincipal(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{AppendAuditEventsFunc: perAuditEvent(audit.record)}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Bare context; simulate the worst case: no actor, no project, not
	// even the internal-caller marker (this represents a malformed test
	// fixture or a future code path that calls the helper without
	// staging context properly). The audit row must still be produced.
	srv.emitInternalSecretBypassAudit(context.Background(),
		"hypothetical_gate", "hypothetical_handler", "thing", "thing-1")

	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)
	assert.Equal(
		t, "internal_secret", detailString(t,
			bypass[0], "caller"),
	)
	assert.Equal(
		t, "thing", bypass[0].ResourceType,
	)
	assert.Equal(
		t, "thing-1", bypass[0].ResourceID,
	)
}

// TestEmitInternalSecretBypassAudit_DetailKeysMatchSchema is a tight
// regression guard: the schema declares `gate`, `caller`, and `handler`
// as REQUIRED fields. A future refactor that renames or drops one of
// them would silently break the audit_detail_schema_test guard. This
// test pins the actual emit shape locally so the failure surfaces here
// at the call site.
func TestEmitInternalSecretBypassAudit_DetailKeysMatchSchema(t *testing.T) {
	t.Parallel()

	audit := &auditCapture{}
	ms := &APIStoreMock{AppendAuditEventsFunc: perAuditEvent(audit.record)}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxInternalCallerKey, true)
	srv.emitInternalSecretBypassAudit(ctx, "g", "h", "r", "")

	bypass := audit.eventuallyByAction(t, domain.AuditActionInternalSecretBypass, 1)
	require.Len(t,
		bypass, 1)

	var details map[string]any
	require.NoError(t, json.Unmarshal(bypass[0].Details, &details))

	for _, key := range []string{"gate", "caller", "handler"} {
		v, ok := details[key].(string)
		assert.False(
			t, !ok || strings.TrimSpace(v) == "")
	}
}

// Regression contract: no write made with the management secret goes
// unrecorded, and neither does a read of run data. Another read leaves no audit event.
func TestManagementSecretRequests(t *testing.T) {
	t.Parallel()
	const project = "55555555-5555-5555-5555-555555555555"
	serve := func(t *testing.T, r *http.Request) (*httptest.ResponseRecorder, *auditCapture, *Server) {
		t.Helper()
		audits := &auditCapture{}
		srv := newTestServer(t, &APIStoreMock{AppendAuditEventsFunc: perAuditEvent(audits.record)}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w, audits, srv
	}

	t.Run("ACC-139 a write its handler does not audit is recorded with its route and outcome", func(t *testing.T) {
		t.Parallel()
		w, audits, _ := serve(t, authedProjectRequest(http.MethodPost, "/v1/sessions/revocations", `{"session_ids":["s-1"]}`, project))
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())

		event := audits.eventuallyByAction(t, domain.AuditActionInternalSecretWrite, 1)[0]

		assert.Equal(t, project, event.ProjectID)
		assert.Equal(t, "route", event.ResourceType)
		assert.JSONEq(t,
			`{"method":"POST","route":"`+event.ResourceID+`","path":"/v1/sessions/revocations","status":204,"authenticated_with":"internal_secret"}`,
			string(event.Details))
	})

	t.Run("ACC-139 an entry of a request with the secret says so beside the user it names", func(t *testing.T) {
		t.Parallel()
		details := markInternalSecret(context.WithValue(t.Context(), ctxInternalCallerKey, true), map[string]any{"name": "a"})
		assert.Equal(t, map[string]any{"name": "a", "authenticated_with": "internal_secret"}, details)
		assert.Equal(t, map[string]any{"name": "a"}, markInternalSecret(t.Context(), map[string]any{"name": "a"}))
	})

	t.Run("ACC-139 a read of run data is recorded, and a refused one or another read is not", func(t *testing.T) {
		t.Parallel()
		audits := &auditCapture{}
		srv := newTestServer(t, &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(audits.record),
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: project}, nil
			},
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				if id != "run-1" {
					return nil, store.ErrRunNotFound
				}
				return &domain.JobRun{ID: id, ProjectID: project, Status: domain.RunStateCompleted}, nil
			},
		}, &mockQueue{}, nil)
		for path, code := range map[string]int{
			"/v1/runs/run-1": http.StatusOK, "/v1/runs/run-2": http.StatusNotFound, "/v1/jobs/job-1": http.StatusOK,
		} {
			r := authedProjectRequest(http.MethodGet, path, "", project)
			r.Header.Set("X-Actor-Id", "user-1")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			require.Equal(t, code, w.Code, "%s: %s", path, w.Body)
		}
		srv.Close()

		events := audits.findByAction(domain.AuditActionInternalSecretRead)
		require.Len(t, events, 1)
		assert.Equal(t, project, events[0].ProjectID)
		assert.Equal(t, "user-1", events[0].ActorID)
		assert.JSONEq(t,
			`{"method":"GET","route":"/v1/runs/{runID}","path":"/v1/runs/run-1","status":200,"authenticated_with":"internal_secret"}`,
			string(events[0].Details))
	})

	t.Run("ACC-139 the routes that read run data", func(t *testing.T) {
		t.Parallel()
		for route, want := range map[string]bool{
			"/v1/runs/": true, "/v1/runs/{runID}/payload": true, "/v1/pipeline-runs/{pipelineRunID}/steps": true,
			"/v1/admin/dlq": true, "/v1/pipeline-dead-letters": true, "/v1/export/runs": true, "/v1/events/{eventKey}": true,
			"/v1/events/stats": false, "/v1/event-sources/": false, "/v1/analytics/runs/summary": false, "/v1/jobs/{jobID}": false,
		} {
			assert.Equal(t, want, readsRunData(route), route)
		}
	})

	t.Run("a write its handler audits is not recorded twice", func(t *testing.T) {
		t.Parallel()
		audits := &auditCapture{}
		srv := newTestServer(t, &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(audits.record),
			GetJobFunc:            jobInOneProject,
			BatchUpdateJobsEnabledFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ bool) (int64, error) {
				return int64(len(ids)), nil
			},
		}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/batch-enable", `{"ids":["job-1"]}`))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		srv.Close()

		assert.NotEmpty(t, audits.findByAction(domain.AuditActionInternalSecretBypass))
		assert.Empty(t, audits.findByAction(domain.AuditActionInternalSecretWrite))
	})

	t.Run("a refused write changed nothing and records nothing", func(t *testing.T) {
		t.Parallel()
		w, audits, srv := serve(t, authedRequest(http.MethodPost, "/v1/sessions/revocations", `{"session_ids":[]}`))
		require.GreaterOrEqual(t, w.Code, http.StatusBadRequest, w.Body.String())
		srv.Close()

		assert.Empty(t, audits.findByAction(domain.AuditActionInternalSecretWrite))
	})

	t.Run("ACC-139 a write that failed on the server is audited, as it may have landed", func(t *testing.T) {
		t.Parallel()
		audits := &auditCapture{}
		srv := newTestServer(t, &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(audits.record),
			RevokeSessionsFunc: func(context.Context, []string, time.Time) error {
				return errors.New("connection lost")
			},
		}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/sessions/revocations", `{"session_ids":["s-1"]}`))
		require.Equal(t, http.StatusInternalServerError, w.Code)

		event := audits.eventuallyByAction(t, domain.AuditActionInternalSecretWrite, 1)[0]

		assert.Contains(t, string(event.Details), `"status":500`)
	})

	t.Run("a project header that is no id does not lose the event", func(t *testing.T) {
		t.Parallel()
		_, audits, _ := serve(t, authedProjectRequest(http.MethodPost, "/v1/sessions/revocations", `{"session_ids":["s-1"]}`, "not-an-id"))

		event := audits.eventuallyByAction(t, domain.AuditActionInternalSecretWrite, 1)[0]

		assert.Empty(t, event.ProjectID)
	})

	t.Run("ACC-139 a read is not audited", func(t *testing.T) {
		t.Parallel()
		_, audits, srv := serve(t, authedProjectRequest(http.MethodGet, "/v1/roles", "", project))
		// Close drains the audit queue.
		srv.Close()

		assert.Empty(t, audits.findByAction(domain.AuditActionInternalSecretWrite))
	})

	t.Run("a wrong secret records no write", func(t *testing.T) {
		t.Parallel()
		r := authedRequest(http.MethodPost, "/v1/sessions/revocations", `{"session_ids":["s-1"]}`)
		r.Header.Set("X-Internal-Secret", "wrong-secret-value")
		w, audits, srv := serve(t, r)
		require.Equal(t, http.StatusUnauthorized, w.Code)
		srv.Close()

		assert.Empty(t, audits.findByAction(domain.AuditActionInternalSecretWrite))
	})
}
