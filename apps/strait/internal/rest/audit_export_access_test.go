package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const auditExportAccessPath = "/v2/audit-events/export?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z&format=ndjson"

func auditExportAccessCall(t *testing.T, ms *APIStoreMock, key *domain.APIKey, rawKey, projectHeader, path string) *httptest.ResponseRecorder {
	t.Helper()
	key.KeyHash = hashAPIKey(rawKey)
	key.KeyPrefix = rawKey[:domain.APIKeyPrefixLen]
	srv := accKeyServer(t, key, ms)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("X-Project-Id", projectHeader)
	req.RemoteAddr = "198.51.100.7:4000"
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w
}

func auditExportAccessStore() *APIStoreMock {
	return &APIStoreMock{
		GetRecordHeadFunc: auditTestRecordHead,
		StreamAuditEventsFunc: func(_ context.Context, projectID string, _ store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
			return fn(&domain.AuditEvent{ID: "entry-of-" + projectID, ProjectID: projectID, Seq: 1})
		},
	}
}

func TestAuditExport_Access(t *testing.T) {
	t.Parallel()
	const rawKey = "strait_audit_export_access_key_000000000000"

	t.Run("REC-099 a key without rbac:manage is refused and nothing is streamed", func(t *testing.T) {
		t.Parallel()
		ms := auditExportAccessStore()
		key := &domain.APIKey{ID: "key-member", ProjectID: "proj-1", Scopes: []string{domain.PermissionJobsRead}}

		w := auditExportAccessCall(t, ms, key, rawKey, "proj-1", auditExportAccessPath)

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
		assert.Empty(t, ms.GetRecordHeadCalls())
		assert.Empty(t, ms.StreamAuditEventsCalls())
	})

	t.Run("REC-099 a key of another project cannot choose the project it exports", func(t *testing.T) {
		t.Parallel()
		ms := auditExportAccessStore()
		key := &domain.APIKey{ID: "key-other", ProjectID: "proj-2", Scopes: []string{domain.PermissionAuditRead}}

		w := auditExportAccessCall(t, ms, key, rawKey, "proj-1", auditExportAccessPath)

		assert.NotContains(t, w.Body.String(), "entry-of-proj-1")
		for _, call := range ms.StreamAuditEventsCalls() {
			assert.Equal(t, "proj-2", call.ProjectID)
		}
		for _, call := range ms.GetRecordHeadCalls() {
			assert.Equal(t, "proj-2", call.Scope.ProjectID())
		}
	})

	t.Run("REC-100 a cursor that no export returned is refused before anything is read", func(t *testing.T) {
		t.Parallel()
		ms := auditExportAccessStore()
		key := &domain.APIKey{ID: "key-admin", ProjectID: "proj-1", Scopes: []string{domain.PermissionAuditRead}}

		w := auditExportAccessCall(t, ms, key, rawKey, "proj-1", auditExportAccessPath+"&cursor=9-1")

		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.Empty(t, ms.StreamAuditEventsCalls())
	})
}
