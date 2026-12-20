package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const orgSyncPath = "/v2/instance/organizations/org-1/members"

type orgSyncCalls struct {
	mu      sync.Mutex
	orgs    []string
	lists   [][]domain.OrgMember
	audited []domain.AuditEvent
}

func orgSyncStore(calls *orgSyncCalls) *APIStoreMock {
	return &APIStoreMock{
		ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
			return store.NewOrgScope(orgID, sessTestProject)
		},
		SyncOrgMembersFunc: func(_ context.Context, org store.OrgScope, members []domain.OrgMember, _ time.Time) ([]string, error) {
			calls.mu.Lock()
			defer calls.mu.Unlock()
			calls.orgs = append(calls.orgs, org.OrgID())
			calls.lists = append(calls.lists, members)
			return []string{"user-gone"}, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
			calls.mu.Lock()
			defer calls.mu.Unlock()
			calls.audited = append(calls.audited, *event)
			return nil
		}),
	}
}

func serveOrgSync(t *testing.T, ms *APIStoreMock, request *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, request)
	return w
}

func TestSyncOrgMembers(t *testing.T) {
	t.Parallel()

	t.Run("the list reaches the organization in the path and records each loss", func(t *testing.T) {
		t.Parallel()
		calls := &orgSyncCalls{}

		w := serveOrgSync(t, orgSyncStore(calls), authedRequest(http.MethodPut, orgSyncPath,
			`{"members":[{"user_id":"user-a","role":"owner"},{"user_id":"user-b","role":"admin,member"},{"user_id":"user-c"}]}`))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.JSONEq(t, `{"members":3,"removed":1}`, w.Body.String())
		assert.Equal(t, []string{"org-1"}, calls.orgs)
		require.Len(t, calls.lists, 1)
		assert.Equal(t, []domain.OrgMember{
			{UserID: "user-a", Role: domain.OrgRoleOwner},
			{UserID: "user-b", Role: domain.OrgRoleAdmin},
			{UserID: "user-c", Role: domain.OrgRoleMember},
		}, calls.lists[0])
		require.Len(t, calls.audited, 4)
		assert.Equal(t, domain.AuditActionPermissionRevoked, calls.audited[0].Action)
		assert.Equal(t, sessTestProject, calls.audited[0].ProjectID)
		for i, wantUser := range []string{"user-a", "user-b", "user-c"} {
			event := calls.audited[i+1]
			assert.Equal(t, domain.AuditActionPermissionGranted, event.Action)
			assert.Equal(t, sessTestProject, event.ProjectID)
			assert.Contains(t, string(event.Details), `"user_id":"`+wantUser+`"`)
		}
	})

	t.Run("adding an organization member records the grant in each project", func(t *testing.T) {
		t.Parallel()
		audits := &auditCapture{}
		ms := &APIStoreMock{
			ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
				return store.NewOrgScope(orgID, sessTestProject, "proj-second")
			},
			AddOrgMemberFunc: func(_ context.Context, _ store.OrgScope, _ string, _ domain.OrgRole, _ time.Time) error {
				return nil
			},
			AppendAuditEventsFunc: perAuditEvent(audits.record),
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		req := authedRequest(http.MethodPut, "/v2/instance/organizations/org-1/members/user-new", `{"role":"owner"}`)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		events := audits.eventuallyByAction(t, domain.AuditActionPermissionGranted, 2)
		projects := map[string]bool{}
		for _, event := range events {
			projects[event.ProjectID] = true
			assert.Contains(t, string(event.Details), `"user_id":"user-new"`)
			assert.Contains(t, string(event.Details), `"source":"org_membership"`)
		}
		assert.Equal(t, map[string]bool{sessTestProject: true, "proj-second": true}, projects)
	})

	for name, refused := range map[string]struct {
		body   string
		status int
	}{
		"an empty list":        {`{"members":[]}`, http.StatusUnprocessableEntity},
		"no list":              {`{}`, http.StatusUnprocessableEntity},
		"a user with no id":    {`{"members":[{"user_id":"","role":"owner"}]}`, http.StatusUnprocessableEntity},
		"a list with no owner": {`{"members":[{"user_id":"user-a","role":"admin"}]}`, http.StatusBadRequest},
		"a user listed twice":  {`{"members":[{"user_id":"user-a","role":"owner"},{"user_id":"user-a"}]}`, http.StatusBadRequest},
		"an unknown role":      {`{"members":[{"user_id":"user-a","role":"owner"},{"user_id":"user-b","role":"root"}]}`, http.StatusBadRequest},
	} {
		t.Run(name+" changes nothing", func(t *testing.T) {
			t.Parallel()
			calls := &orgSyncCalls{}

			w := serveOrgSync(t, orgSyncStore(calls), authedRequest(http.MethodPut, orgSyncPath, refused.body))

			assert.Equal(t, refused.status, w.Code, w.Body.String())
			assert.Empty(t, calls.lists)
		})
	}

	t.Run("an API key cannot sync members", func(t *testing.T) {
		t.Parallel()
		calls := &orgSyncCalls{}
		ms := orgSyncStore(calls)
		ms.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: sessTestProject, OrgID: "org-1", Scopes: []string{domain.PermissionAll}}, nil
		}
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPut, orgSyncPath, nil)
		request.Header.Set("Authorization", "Bearer strait_0123456789abcdef0123456789abcdef")

		w := serveOrgSync(t, ms, request)

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Empty(t, calls.lists)
	})
}
