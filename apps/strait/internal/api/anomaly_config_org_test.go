package api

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

// A change to an organization's thresholds is recorded in a project of that
// organization, never in the audit log of another one.
func TestAnomalyConfigWriteStaysInItsOrganization(t *testing.T) {
	t.Parallel()
	put := func(t *testing.T, project string) (int, int, []string) {
		t.Helper()
		var recordedIn []string
		anomalies := &mockAnomalyService{}
		srv := newUsageTestServerFull(t, usageTestServerOpts{
			anomalySvc: anomalies,
			store: &APIStoreMock{
				ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
					return store.NewOrgScope(orgID, "proj-in-org")
				},
				AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
					if event.Action == domain.AuditActionAnomalyConfigUpdated {
						recordedIn = append(recordedIn, event.ProjectID)
					}
					return nil
				}),
			},
		})
		r := authedRequest(http.MethodPut, "/v1/anomaly-config?org_id=org-1", `{"warning_threshold":2,"critical_threshold":3}`)
		if project != "" {
			r.Header.Set("X-Project-Id", project)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w.Code, anomalies.setCalls, recordedIn
	}

	t.Run("ACC-139 the management secret naming another organization's project is refused", func(t *testing.T) {
		t.Parallel()
		code, writes, recordedIn := put(t, "proj-elsewhere")

		require.Equal(t, http.StatusNotFound, code)
		assert.Zero(t, writes)
		assert.Empty(t, recordedIn)
	})

	t.Run("ACC-139 the management secret naming a project of the organization records there", func(t *testing.T) {
		t.Parallel()
		code, writes, recordedIn := put(t, "proj-in-org")

		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, 1, writes)
		assert.Equal(t, []string{"proj-in-org"}, recordedIn)
	})

	t.Run("ACC-139 the management secret naming no project records in the organization", func(t *testing.T) {
		t.Parallel()
		code, writes, recordedIn := put(t, "")

		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, 1, writes)
		assert.Equal(t, []string{"proj-in-org"}, recordedIn)
	})
}
