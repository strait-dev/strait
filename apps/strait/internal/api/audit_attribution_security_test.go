package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestAuditEventForAnotherProjectIsWrittenToThatProjectsChain(t *testing.T) {
	t.Parallel()
	audit := &auditCapture{}
	ms := &APIStoreMock{
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := store.ProjectScopedContext(auditShutdownContext(), "proj-a")
	srv.emitAuditEvent(auditContextWithProject(ctx, "proj-b"), domain.AuditActionProjectSettingsUpdated, "project_settings", "proj-b", map[string]any{"changes": "x"})

	events := audit.eventuallyByAction(t, domain.AuditActionProjectSettingsUpdated, 1)
	require.Len(t, events, 1)
	assert.Equal(t, "proj-b", events[0].ProjectID)
}

func TestOrgMemberFanOutRecordsEachProjectInItsOwnChain(t *testing.T) {
	t.Parallel()
	audit := &auditCapture{}
	ms := &APIStoreMock{
		ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
			return store.NewOrgScope(orgID, "proj-a", "proj-b")
		},
		AddOrgMemberFunc: func(context.Context, store.OrgScope, string, domain.OrgRole) error {
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(audit.record),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	req := authedProjectRequest(http.MethodPut, "/v1/organizations/org-1/members/user-new", `{"role":"member"}`, "proj-a")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())

	events := audit.eventuallyByAction(t, domain.AuditActionPermissionGranted, 2)
	projects := map[string]bool{}
	for _, ev := range events {
		projects[ev.ProjectID] = true
	}
	assert.Equal(t, map[string]bool{"proj-a": true, "proj-b": true}, projects)
}

func TestCrossProjectProjectBudgetAuditLandsInTargetProject(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var events []*domain.AuditEvent
	ms := withProjectOrgs(&APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID: "key-1", ProjectID: "proj-a", OrgID: "org-1",
				Scopes: []string{domain.ScopeProjectsManage, domain.ScopeProjectsRead},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			mu.Lock()
			defer mu.Unlock()
			clone := *ev
			events = append(events, &clone)
			return nil
		}),
	}, map[string]string{"proj-a": "org-1", "proj-b": "org-1"})
	srv := newUsageTestServerFull(t, usageTestServerOpts{store: ms, budgetSvc: &mockBudgetService{}})

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/v1/project-budget", strings.NewReader(`{"project_id":"proj-b","budget_microusd":1,"action":"warn"}`))
	r.Header.Set("Authorization", "Bearer strait_testkey")
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, ev := range events {
			if ev.Action == domain.AuditActionProjectBudgetUpdated && ev.ProjectID == "proj-b" {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond)
}
