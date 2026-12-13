//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"errors"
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

type accAuditRecorder struct {
	mu     sync.Mutex
	events []*domain.AuditEvent
}

func (a *accAuditRecorder) create(_ context.Context, ev *domain.AuditEvent) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, ev)
	return nil
}

func (a *accAuditRecorder) byAction(action string) []*domain.AuditEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []*domain.AuditEvent
	for _, ev := range a.events {
		if ev.Action == action {
			out = append(out, ev)
		}
	}
	return out
}

func accAdminKeyRequest(rawKey, method, path, body string) *http.Request {
	r := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+rawKey)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Project-Id", "proj-1")
	r.RemoteAddr = "198.51.100.9:5000"
	return r
}

func TestAccessAuditActorP2(t *testing.T) {
	t.Parallel()

	const rawKey = "strait_audit_actor_key_for_testing_00001"
	adminKey := &domain.APIKey{
		ID: "key-actor", ProjectID: "proj-1", Name: "admin", KeyHash: hashAPIKey(rawKey),
		KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.ScopeAll},
	}

	t.Run("ACC-133 audit events for key, role and member changes carry the calling key as the actor", func(t *testing.T) {
		t.Parallel()
		rec := &accAuditRecorder{}
		ms := &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(rec.create),
			CreateAPIKeyFunc: func(_ context.Context, key *domain.APIKey) error {
				key.ID = "key-new"
				key.CreatedAt = time.Now()
				return nil
			},
			GetAPIKeyByIDFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: id, ProjectID: "proj-1", Name: "victim", Scopes: []string{domain.ScopeJobsRead}}, nil
			},
			RevokeAPIKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string) error { return nil },
			CreateProjectRoleFunc: func(_ context.Context, role *domain.ProjectRole) error {
				role.ID = "role-new"
				return nil
			},
			GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
				return &domain.ProjectRole{ID: id, ProjectID: "proj-1", Name: "r", Permissions: []string{domain.ScopeJobsRead}}, nil
			},
			AssignMemberRoleFunc: func(_ context.Context, m *domain.ProjectMemberRole) error {
				m.ID = "member-new"
				return nil
			},
			GetMemberRoleFunc:    func(_ context.Context, _, _ string) (*domain.ProjectMemberRole, error) { return nil, nil },
			RemoveMemberRoleFunc: func(_ context.Context, _, _ string) error { return nil },
		}
		srv := accKeyServer(t, adminKey, ms)

		calls := []struct {
			action, method, path, body string
			wantStatus                 int
		}{
			{domain.AuditActionAPIKeyCreated, http.MethodPost, "/v1/api-keys", `{"project_id":"proj-1","name":"n","scopes":["jobs:read"],"expires_in_days":30}`, http.StatusCreated},
			{domain.AuditActionAPIKeyRevoked, http.MethodDelete, "/v1/api-keys/key-victim", ``, http.StatusOK},
			{domain.AuditActionRoleCreated, http.MethodPost, "/v1/roles", `{"name":"deployer","permissions":["jobs:read"]}`, http.StatusCreated},
			{domain.AuditActionPermissionGranted, http.MethodPost, "/v1/members", `{"user_id":"user-9","role_id":"role-1"}`, http.StatusCreated},
			{domain.AuditActionPermissionRevoked, http.MethodDelete, "/v1/members/user-9", ``, http.StatusNoContent},
		}
		for _, c := range calls {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, accAdminKeyRequest(rawKey, c.method, c.path, c.body))
			require.Equal(t, c.wantStatus, w.Code, "%s %s: %s", c.method, c.path, w.Body.String())

			evs := rec.byAction(c.action)
			require.Len(t, evs, 1, c.action)
			assert.Equal(t, "apikey:key-actor", evs[0].ActorID, c.action)
			assert.Equal(t, "api_key", evs[0].ActorType, c.action)
			assert.Equal(t, "proj-1", evs[0].ProjectID, c.action)
		}
	})

	t.Run("ACC-148 a failed key, role or member write leaves no audit event and no success body", func(t *testing.T) {
		t.Parallel()
		rec := &accAuditRecorder{}
		boom := errors.New("write failed")
		ms := &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(rec.create),
			CreateAPIKeyFunc:      func(_ context.Context, _ *domain.APIKey) error { return boom },
			CreateProjectRoleFunc: func(_ context.Context, _ *domain.ProjectRole) error {
				return boom
			},
			GetProjectRoleFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
				return &domain.ProjectRole{ID: id, ProjectID: "proj-1", Name: "r", Permissions: []string{domain.ScopeJobsRead}}, nil
			},
			GetMemberRoleFunc:    func(_ context.Context, _, _ string) (*domain.ProjectMemberRole, error) { return nil, nil },
			AssignMemberRoleFunc: func(_ context.Context, _ *domain.ProjectMemberRole) error { return boom },
		}
		srv := accKeyServer(t, adminKey, ms)

		for _, c := range []struct{ method, path, body string }{
			{http.MethodPost, "/v1/api-keys", `{"project_id":"proj-1","name":"n","scopes":["jobs:read"],"expires_in_days":30}`},
			{http.MethodPost, "/v1/roles", `{"name":"deployer","permissions":["jobs:read"]}`},
			{http.MethodPost, "/v1/members", `{"user_id":"user-9","role_id":"role-1"}`},
		} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, accAdminKeyRequest(rawKey, c.method, c.path, c.body))
			require.Equal(t, http.StatusInternalServerError, w.Code, "%s %s: %s", c.method, c.path, w.Body.String())
			assert.NotContains(t, w.Body.String(), "strait_", "no key material in a failed create")
		}

		rec.mu.Lock()
		defer rec.mu.Unlock()
		assert.Empty(t, rec.events, "a write that failed must not leave an audit event behind")
	})
}
