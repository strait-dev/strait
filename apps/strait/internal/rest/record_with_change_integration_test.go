//go:build integration

package rest

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
	"strait/internal/usage"
)

// TestREC001_AChangeAndItsEntryAreOne refuses the Record entry of each change, which then must not have happened, and
// lets the same request through after that.
func TestREC001_AChangeAndItsEntryAreOne(t *testing.T) {
	f := newCreatorAPI(t)
	queries, ok := f.srv.store.(*store.Queries)
	require.True(t, ok)
	f.srv.budgetService = usage.NewBudgets(usage.NewPGBudgetStore(queries), slog.Default())
	routed, ok := store.RouteByContext(f.pool).(usage.CostDB)
	require.True(t, ok)
	f.srv.anomalyService = insights.NewService(insights.NewPgStore(routed))

	home := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("Home")))
	other := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("Other")))
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := f.db.Pool.Exec(context.Background(), sql, args...)
		require.NoError(t, err)
	}
	exec(`CREATE FUNCTION refuse_entry() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no entry'; END $$`)
	t.Cleanup(func() { exec(`DROP FUNCTION IF EXISTS refuse_entry() CASCADE`) })

	internal := func(method, path, project, body string) func() *httptest.ResponseRecorder {
		return func() *httptest.ResponseRecorder { return f.internal(method, path, project, body) }
	}
	owner := func(method, path, project, body string) func() *httptest.ResponseRecorder {
		return func() *httptest.ResponseRecorder { return f.as(t, "owner", project, method, path, body) }
	}
	org, budgets := "/v2/instance/organizations/"+f.orgID, "/v2/organizations/"+f.orgID
	letter := domain.NewIDString()
	require.NoError(t, f.admin.CreateAuditEventDeadletter(t.Context(), &domain.AuditEvent{
		ID: letter, ProjectID: home.ID, ActorID: "owner", ActorType: "user", Action: domain.AuditActionJobCreated, ResourceType: "job", ResourceID: "job-1",
	}, "down", 3))

	for _, change := range []struct {
		name   string
		send   func() *httptest.ResponseRecorder
		status int
		action string
		// state is one number that the change moves, and entries how many it leaves.
		state   string
		args    []any
		entries int
	}{
		{"a project is created while another is open", owner(http.MethodPost, "/v2/projects", home.ID, f.body("Third")), http.StatusCreated, domain.AuditActionProjectCreated, `SELECT count(*) FROM projects`, nil, 1},
		{"a project is suspended", internal(http.MethodPost, "/v2/instance/projects/"+other.ID+"/suspend", "", ""), http.StatusOK, domain.AuditActionProjectSuspended, `SELECT count(*) FROM projects WHERE suspended_at IS NOT NULL`, nil, 1},
		{"a project is resumed", internal(http.MethodPost, "/v2/instance/projects/"+other.ID+"/resume", "", ""), http.StatusOK, domain.AuditActionProjectResumed, `SELECT count(*) FROM projects WHERE suspended_at IS NOT NULL`, nil, 1},
		{"a person joins the organization", internal(http.MethodPut, org+"/members/new", home.ID, memberBody("member")), http.StatusOK, domain.AuditActionPermissionGranted, `SELECT count(*) FROM org_members`, nil, 3},
		{"a person leaves the organization", internal(http.MethodDelete, org+"/members/new", "", memberBody("")), http.StatusNoContent, domain.AuditActionPermissionRevoked, `SELECT count(*) FROM org_members`, nil, 3},
		{"the members are replaced", internal(http.MethodPut, org+"/members", "", `{"members":[{"user_id":"owner","role":"owner"},{"user_id":"manager","role":"admin"}],"read_at":"`+time.Now().UTC().Format(time.RFC3339Nano)+`"}`), http.StatusOK, domain.AuditActionPermissionRevoked, `SELECT count(*) FROM org_members`, nil, 3},
		{"the organization gets a budget", internal(http.MethodPost, budgets+"/cost-budgets", "", `{"period":"day","limit_microusd":1000000,"on_breach":"warn"}`), http.StatusCreated, domain.AuditActionCostBudgetUpdated, `SELECT count(*) FROM cost_budgets`, nil, 1},
		{"the days of the budget start elsewhere", owner(http.MethodPatch, budgets+"/cost-budget-timezone", home.ID, `{"timezone":"Asia/Tokyo"}`), http.StatusOK, domain.AuditActionCostBudgetTimezoneUpdated, `SELECT count(*) FROM organizations WHERE timezone = 'Asia/Tokyo'`, nil, 1},
		{"the anomaly settings change", owner(http.MethodPatch, budgets+"/anomaly-settings", home.ID, `{"critical_threshold":9}`), http.StatusOK, domain.AuditActionAnomalyConfigUpdated, `SELECT count(*) FROM anomaly_settings`, nil, 1},
		{"the export cap changes", internal(http.MethodPatch, "/v2/instance/projects/"+home.ID+"/audit-export-cap", home.ID, `{"row_cap":5}`), http.StatusOK, domain.AuditActionExportCapUpdated, `SELECT COALESCE(sum(audit_export_row_cap), 0)::int FROM project_settings WHERE project_id = $1`, []any{home.ID}, 1},
		{"a dead letter of the Record is written again", internal(http.MethodPost, "/v2/instance/audit-dead-letters/"+letter+"/replay", home.ID, ""), http.StatusOK, domain.AuditActionDeadletterReplayed, `SELECT count(*) FROM audit_events_deadletter`, nil, 1},
		{"a project is deleted", owner(http.MethodDelete, "/v2/projects/"+other.ID, other.ID, ""), http.StatusNoContent, domain.AuditActionProjectDeleted, `SELECT count(*) FROM projects WHERE deleted_at IS NOT NULL`, nil, 1},
	} {
		t.Run(change.name, func(t *testing.T) {
			entries := func() int {
				return f.count(t, `SELECT count(*) FROM record_entries WHERE action = $1`, change.action)
			}
			was, had := f.count(t, change.state, change.args...), entries()

			exec(`CREATE TRIGGER refuse_entry BEFORE INSERT ON record_entries FOR EACH ROW EXECUTE FUNCTION refuse_entry()`)
			refused := change.send()
			exec(`DROP TRIGGER refuse_entry ON record_entries`)
			assert.Equal(t, http.StatusInternalServerError, refused.Code, refused.Body.String())
			assert.Equal(t, was, f.count(t, change.state, change.args...), "the change is undone with its entry")
			assert.Equal(t, had, entries())

			done := change.send()
			require.Equal(t, change.status, done.Code, done.Body.String())
			assert.NotEqual(t, was, f.count(t, change.state, change.args...))
			assert.Equal(t, had+change.entries, entries())
		})
	}
}
