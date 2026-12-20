//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// approvalAPI is the API over the approvals module, with one project whose people
// hold a role each.
type approvalAPI struct {
	appRoleAPI

	project string
	service *approvals.Service
	runs    approvals.Runs
	woken   *atomic.Int64
}

// countedRuns stands for the owner of the runs: it counts the runs it wakes.
type countedRuns struct {
	q     *store.Queries
	woken *atomic.Int64
}

func (r countedRuns) InTx(ctx context.Context, fn func(context.Context, approvals.Tx) error) error {
	return r.q.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		return fn(ctx, countedTx{q: q, woken: r.woken})
	})
}

type countedTx struct {
	q     *store.Queries
	woken *atomic.Int64
}

func (t countedTx) Queries() *store.Queries { return t.q }

func (t countedTx) LockRuns(ctx context.Context, runs []approvals.Run) ([]approvals.Run, error) {
	return t.q.LockRunsOfApprovals(ctx, runs)
}

func (t countedTx) Wake(_ context.Context, outcomes []approvals.Outcome) error {
	t.woken.Add(int64(len(outcomes)))
	return nil
}

func newApprovalAPI(t *testing.T) approvalAPI {
	t.Helper()
	ctx := context.Background()
	api := newAppRoleAPI(t)
	queries, ok := api.srv.store.(*store.Queries)
	require.True(t, ok)
	key, err := store.DeriveAuditSigningKey("approvals-api-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)

	woken := &atomic.Int64{}
	runs := countedRuns{q: queries, woken: woken}
	service, err := approvals.New(approvals.Config{
		Permission: domain.PermissionApprovalsDecide, Reads: queries, Runs: runs,
		Channels: []approvals.Channel{approvals.Dashboard{}, approvals.Notifications{}}, CallerRecordsRefusals: true,
	})
	require.NoError(t, err)
	api.srv.approvals = service

	project := testutil.ID("approvals-api-" + t.Name())
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-approvals-api", Name: "approvals"}))
	a := approvalAPI{appRoleAPI: api, project: project, service: service, runs: runs, woken: woken}
	for person, permissions := range map[string][]string{
		"ana": {domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide}, "bo": {domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide},
		"outsider": {domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide}, "viewer": {domain.PermissionApprovalsRead},
	} {
		role := testutil.ID("approvals-api-role-" + t.Name() + person)
		a.exec(t, `INSERT INTO project_roles (id, project_id, name, permissions) VALUES ($1, $2, $3, $4)`, role, project, person, permissions)
		a.exec(t, `INSERT INTO project_member_roles (project_id, user_id, role_id) VALUES ($1, $2, $3)`, project, person, role)
	}
	return a
}

func (a approvalAPI) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := a.db.Pool.Exec(context.Background(), query, args...)
	require.NoError(t, err)
}

// ask requests the approval of a critical action of a running pipeline run.
func (a approvalAPI) ask(t *testing.T, name string) *approvals.Approval {
	t.Helper()
	pipeline, run := testutil.ID("approvals-api-pipeline-"+name), testutil.ID("approvals-api-run-"+name)
	a.exec(t, `INSERT INTO pipelines (id, project_id, name, slug) VALUES ($1, $2, $3, $3)`, pipeline, a.project, name)
	a.exec(t, `INSERT INTO runs (kind, max_parallel_steps, id, definition_id, project_id, state, triggered_by) VALUES ('pipeline', 0, $1, $2, $3, 'running', 'manual')`,
		run, pipeline, a.project)
	scope := testutil.AccessProjectScope(a.project)
	var asked *approvals.Approval
	require.NoError(t, a.runs.InTx(store.ProjectScopedContext(t.Context(), a.project), func(ctx context.Context, tx approvals.Tx) (err error) {
		asked, err = a.service.RequestAction(ctx, tx.Queries(), scope, approvals.ActionRequest{
			ActionID: testutil.ID("approvals-api-action-" + name), RunID: run, Subject: approvals.Subject{RiskTier: "critical"},
			RequestedBy: "bo", Summary: "Send the invoice",
		})
		return err
	}))
	return asked
}

// as sends a request of the dashboard for a person.
func (a approvalAPI) as(person, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", a.project)
	if person != "" {
		req.Header.Set("X-Actor-Id", person)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

// key makes an API key of the project.
func (a approvalAPI) key(t *testing.T, name, environmentID string, scopes ...string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": a.project, "name": name, "environment_id": environmentID, "expires_in_days": 1, "scopes": scopes,
	})
	require.NoError(t, err)
	rec := a.internal(http.MethodPost, "/v2/api-keys", a.project, string(body))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	return answered[CreateAPIKeyResponse](t, rec, http.StatusCreated).Key
}

func answered[T any](t *testing.T, rec *httptest.ResponseRecorder, code int) T {
	t.Helper()
	require.Equal(t, code, rec.Code, rec.Body.String())
	var body T
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	return body
}

func (a approvalAPI) entries(t *testing.T, action, resource string) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = $2 AND subject_id = $3`, a.project, action, resource)
}

const (
	answerApprove = `{"verdict":"approve","reason_code":"approved_as_requested"}`
	answerReject  = `{"verdict":"reject","reason_code":"too_risky","note":"Ask finance first"}`
	criticalRoute = `{"name":"critical actions","risk_tier":"critical","approvers":["ana","bo"],"timeout_secs":3600}`
)

// TestApprovalsAPI drives the approval routes through the middleware a deployment
// runs, as the role it connects as.
func TestApprovalsAPI(t *testing.T) {
	a := newApprovalAPI(t)
	route := answered[ApprovalRouteResponse](t, a.as("root", http.MethodPost, "/v2/approval-routes", criticalRoute), http.StatusCreated)
	decide := func(id string) string { return "/v2/approvals/" + id + "/decide" }

	t.Run("APPR-060 a person sees what waits for them and what they may answer", func(t *testing.T) {
		asked := a.ask(t, "sees")
		page := answered[Page[ApprovalResponse]](t, a.as("ana", http.MethodGet, "/v2/approvals?waiting=true", ""), http.StatusOK)
		require.Len(t, page.Data, 1)
		assert.Equal(t, asked.ID, page.Data[0].ID)
		assert.True(t, page.Data[0].CanApprove)
		assert.Contains(t, page.Data[0].ReasonCodes.Reject, approvals.ReasonTooRisky)

		own := answered[ApprovalResponse](t, a.as("bo", http.MethodGet, "/v2/approvals/"+asked.ID, ""), http.StatusOK)
		assert.False(t, own.CanApprove, "bo asked for it")
		assert.True(t, own.CanReject)

		assert.Empty(t, answered[Page[ApprovalResponse]](t, a.as("outsider", http.MethodGet, "/v2/approvals", ""), http.StatusOK).Data)
		assert.Equal(t, http.StatusNotFound, a.as("outsider", http.MethodGet, "/v2/approvals/"+asked.ID, "").Code)
	})

	t.Run("APPR-060 the pages of the list hold every approval once", func(t *testing.T) {
		a.ask(t, "page-1")
		a.ask(t, "page-2")
		first := answered[Page[ApprovalResponse]](t, a.as("ana", http.MethodGet, "/v2/approvals?limit=2", ""), http.StatusOK)
		require.Len(t, first.Data, 2)
		require.NotNil(t, first.NextCursor)
		second := answered[Page[ApprovalResponse]](t, a.as("ana", http.MethodGet, "/v2/approvals?limit=2&cursor="+*first.NextCursor, ""), http.StatusOK)
		require.Len(t, second.Data, 1)
		assert.False(t, second.HasMore)
		assert.NotContains(t, []string{first.Data[0].ID, first.Data[1].ID}, second.Data[0].ID)
		assert.Equal(t, http.StatusBadRequest, a.as("ana", http.MethodGet, "/v2/approvals?cursor=nonsense", "").Code)
		assert.Equal(t, http.StatusBadRequest, a.as("ana", http.MethodGet, "/v2/approvals?status=nonsense", "").Code)
	})

	t.Run("REST-095 an answer wins once, a repeat returns it and another one is a conflict", func(t *testing.T) {
		asked, before := a.ask(t, "once"), a.woken.Load()
		won := answered[DecideApprovalResponse](t, a.as("ana", http.MethodPost, decide(asked.ID), answerReject), http.StatusOK)
		assert.Equal(t, approvals.StateRejected, won.Approval.Status)
		assert.False(t, won.Repeated)
		require.NotNil(t, won.Approval.Decision)
		assert.Equal(t, "ana", won.Approval.Decision.ActorID)
		assert.Equal(t, "Ask finance first", won.Approval.Decision.Note)

		assert.True(t, answered[DecideApprovalResponse](t, a.as("ana", http.MethodPost, decide(asked.ID), answerReject), http.StatusOK).Repeated)
		late := a.as("bo", http.MethodPost, decide(asked.ID), answerReject)
		assert.Equal(t, http.StatusConflict, late.Code, late.Body.String())
		assert.Contains(t, late.Body.String(), ErrorCodeConflict)

		assert.Equal(t, int64(1), a.woken.Load()-before)
		assert.Equal(t, 1, a.entries(t, approvals.ActionRejected, asked.ID))
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND subject_id = $2
			AND action = 'approval.rejected' AND actor_id = 'ana' AND actor_type = 'user'`, a.project, asked.ID))
	})

	t.Run("APPR-031 a repeat with the same idempotency key returns the first answer", func(t *testing.T) {
		asked := a.ask(t, "key")
		answered[DecideApprovalResponse](t, a.as("ana", http.MethodPost, decide(asked.ID), answerApprove, "Idempotency-Key", "one"), http.StatusOK)
		again := answered[DecideApprovalResponse](t, a.as("ana", http.MethodPost, decide(asked.ID), answerReject, "Idempotency-Key", "one"), http.StatusOK)
		assert.True(t, again.Repeated)
		assert.Equal(t, approvals.StateApproved, again.Approval.Status)
	})

	t.Run("APPR-024 who asked cannot approve, and the attempt is in the audit log", func(t *testing.T) {
		asked := a.ask(t, "self")
		assert.Equal(t, http.StatusForbidden, a.as("bo", http.MethodPost, decide(asked.ID), answerApprove).Code)
		assert.Eventually(t, func() bool { return a.entries(t, approvals.ActionRefused, asked.ID) == 1 }, 10*time.Second, 20*time.Millisecond)
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM approvals WHERE id = $1 AND state = 'pending'`, asked.ID))
	})

	t.Run("APPR-019 somebody who may not answer learns nothing", func(t *testing.T) {
		asked := a.ask(t, "stranger")
		refused := a.as("outsider", http.MethodPost, decide(asked.ID), answerApprove)
		missing := a.as("outsider", http.MethodPost, decide(testutil.ID("no such approval")), answerApprove)
		assert.Equal(t, http.StatusNotFound, refused.Code)
		assert.Equal(t, http.StatusNotFound, missing.Code)
		message := func(rec *httptest.ResponseRecorder) any {
			var body struct {
				Error map[string]any `json:"error"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
			return body.Error["message"]
		}
		assert.Equal(t, message(missing), message(refused))
		assert.Equal(t, http.StatusForbidden, a.as("viewer", http.MethodPost, decide(asked.ID), answerApprove).Code)
		assert.Eventually(t, func() bool { return a.entries(t, approvals.ActionRefused, asked.ID) == 1 }, 10*time.Second, 20*time.Millisecond)
	})

	t.Run("APPR-025 the internal secret and an API key do not answer for a person", func(t *testing.T) {
		asked := a.ask(t, "machines")
		assert.Equal(t, http.StatusForbidden, a.as("", http.MethodPost, decide(asked.ID), answerApprove).Code)
		key := a.key(t, "approver", "", domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide)
		assert.Equal(t, http.StatusNotFound, a.bearer(http.MethodPost, decide(asked.ID), key, answerApprove).Code)
		reader := a.key(t, "reader", "", domain.PermissionApprovalsRead)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPost, decide(asked.ID), reader, answerApprove).Code)
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM approvals WHERE id = $1 AND state = 'pending'`, asked.ID))
	})

	t.Run("an edit is refused and the approval waits on", func(t *testing.T) {
		asked := a.ask(t, "edit")
		for _, body := range []string{
			`{"verdict":"edit_then_approve","reason_code":"approved_as_requested"}`, `{"verdict":"approve","reason_code":"no_such_code"}`,
			`{"verdict":"approve"}`, `{"verdict":"shrug","reason_code":"approved_as_requested"}`,
		} {
			rec := a.as("ana", http.MethodPost, decide(asked.ID), body)
			assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, rec.Code, "%s: %s", body, rec.Body.String())
		}
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM approvals WHERE id = $1 AND state = 'pending'`, asked.ID))
	})

	t.Run("APPR-021 another project finds neither the approval nor the route", func(t *testing.T) {
		asked := a.ask(t, "tenant")
		other := a
		other.project = testutil.ID("approvals-api-other")
		require.NoError(t, a.admin.CreateProject(t.Context(), &domain.Project{ID: other.project, OrgID: "org-approvals-other", Name: "other"}))
		assert.Equal(t, http.StatusNotFound, other.as("", http.MethodGet, "/v2/approvals/"+asked.ID, "").Code)
		assert.Empty(t, answered[Page[ApprovalResponse]](t, other.as("", http.MethodGet, "/v2/approvals", ""), http.StatusOK).Data)
		assert.Equal(t, http.StatusNotFound, other.as("", http.MethodGet, "/v2/approval-routes/"+route.ID, "").Code)
		assert.Equal(t, http.StatusNotFound, other.as("", http.MethodPatch, "/v2/approval-routes/"+route.ID, criticalRoute).Code)
		assert.Equal(t, http.StatusNotFound, other.as("", http.MethodDelete, "/v2/approval-routes/"+route.ID, "").Code)
	})
}

// TestApprovalRoutesAPI drives the routes over who decides.
func TestApprovalRoutesAPI(t *testing.T) {
	a := newApprovalAPI(t)
	admin := a.key(t, "admin", "", domain.PermissionApprovalsRead, domain.PermissionRBACManage)
	const routes, settings = "/v2/approval-routes", "/v2/settings/approvals"

	t.Run("a route is created, read, replaced and archived, each with its entry", func(t *testing.T) {
		made := answered[ApprovalRouteResponse](t, a.bearer(http.MethodPost, routes, admin, criticalRoute), http.StatusCreated)
		assert.Equal(t, 3600, made.TimeoutSecs)
		assert.Equal(t, string(approvals.TimeoutReject), made.TimeoutOutcome)
		path := routes + "/" + made.ID
		assert.Equal(t, made, answered[ApprovalRouteResponse](t, a.bearer(http.MethodGet, path, admin, ""), http.StatusOK))

		changed := answered[ApprovalRouteResponse](t, a.bearer(http.MethodPatch, path, admin,
			`{"name":"critical actions","risk_tier":"critical","approvers":["ana"],"escalate_to":["bo"],"escalate_after_secs":60,"timeout_secs":120}`), http.StatusOK)
		assert.Equal(t, []string{"ana"}, changed.Approvers)
		assert.Equal(t, 60, changed.EscalateAfterSecs)
		assert.Len(t, answered[Page[ApprovalRouteResponse]](t, a.bearer(http.MethodGet, routes, admin, ""), http.StatusOK).Data, 1)

		assert.Equal(t, http.StatusNoContent, a.bearer(http.MethodDelete, path, admin, "").Code)
		assert.Equal(t, http.StatusNotFound, a.bearer(http.MethodGet, path, admin, "").Code)
		assert.Empty(t, answered[Page[ApprovalRouteResponse]](t, a.bearer(http.MethodGet, routes, admin, ""), http.StatusOK).Data)
		for _, action := range []string{
			domain.AuditActionApprovalRouteCreated, domain.AuditActionApprovalRouteUpdated, domain.AuditActionApprovalRouteArchived,
		} {
			assert.Equal(t, 1, a.entries(t, action, made.ID), action)
		}
	})

	t.Run("APPR-006 a route that could leave an action waiting for nobody is refused", func(t *testing.T) {
		for _, body := range []string{
			`{"name":"a","risk_tier":"critical","approvers":[]}`, `{"name":"a","approvers":["ana"]}`,
			`{"name":"a","risk_tier":"critical","approvers":["any:member"]}`,
			`{"name":"a","risk_tier":"critical","approvers":["ana"],"timeout_secs":9223372036854775807}`,
		} {
			rec := a.bearer(http.MethodPost, routes, admin, body)
			assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, rec.Code, "%s: %s", body, rec.Body.String())
		}
	})

	t.Run("who may only decide cannot change who decides", func(t *testing.T) {
		approver := a.key(t, "approver", "", domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPost, routes, approver, criticalRoute).Code)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPatch, settings, approver, `{"allow_self_approval":true}`).Code)
		assert.Equal(t, http.StatusOK, a.bearer(http.MethodGet, settings, approver, "").Code)
	})

	t.Run("a key of one environment does not reach them", func(t *testing.T) {
		env := &domain.Environment{Name: "staging", Slug: "staging"}
		require.NoError(t, a.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(a.project), env))
		// A bound key cannot even hold the project-wide scope that changes who decides.
		body, err := json.Marshal(map[string]any{
			"project_id": a.project, "name": "bound-admin", "environment_id": env.ID, "expires_in_days": 1,
			"scopes": []string{domain.PermissionApprovalsRead, domain.PermissionRBACManage},
		})
		require.NoError(t, err)
		assert.Equal(t, http.StatusBadRequest, a.internal(http.MethodPost, "/v2/api-keys", a.project, string(body)).Code)
		bound := a.key(t, "bound", env.ID, domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodGet, routes, bound, "").Code)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPost, routes, bound, criticalRoute).Code)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPatch, settings, bound, `{"allow_self_approval":true}`).Code)
	})

	t.Run("the settings are replaced, with an entry", func(t *testing.T) {
		before := answered[ApprovalSettingsBody](t, a.bearer(http.MethodGet, settings, admin, ""), http.StatusOK)
		assert.Equal(t, ApprovalSettingsBody{ReasonCodes: []string{}}, before)
		want := ApprovalSettingsBody{AllowSelfApproval: true, ReasonCodes: []string{"budget_frozen"}}
		body := `{"allow_self_approval":true,"reason_codes":["budget_frozen"]}`
		assert.Equal(t, want, answered[ApprovalSettingsBody](t, a.bearer(http.MethodPatch, settings, admin, body), http.StatusOK))
		assert.Equal(t, want, answered[ApprovalSettingsBody](t, a.bearer(http.MethodGet, settings, admin, ""), http.StatusOK))
		assert.Equal(t, 1, a.entries(t, domain.AuditActionApprovalSettingsReplaced, a.project))
		assert.Equal(t, http.StatusBadRequest, a.bearer(http.MethodPatch, settings, admin, `{"reason_codes":["timed_out"]}`).Code)
	})
}
