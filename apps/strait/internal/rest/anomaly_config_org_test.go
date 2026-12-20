package rest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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
		r := authedRequest(http.MethodPatch, "/v2/organizations/org-1/anomaly-settings", `{"warning_threshold":2,"critical_threshold":3}`)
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

// A person changes the thresholds by their role in the organization, as they read them, and no role in a project
// stands in for it. The entry of the change names them.
func TestAnomalyConfigWriteOfAPerson(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	for name, c := range map[string]struct {
		role        domain.OrgRole
		projectRole string
		orgID       string
		want        int
	}{
		"an owner":                          {domain.OrgRoleOwner, "", "org-1", http.StatusOK},
		"an admin":                          {domain.OrgRoleAdmin, "", "org-1", http.StatusOK},
		"a project admin who is a member":   {domain.OrgRoleMember, "admin", "org-1", http.StatusForbidden},
		"the owner of another organization": {domain.OrgRoleOwner, "admin", "org-2", http.StatusNotFound},
	} {
		for _, named := range []bool{true, false} {
			t.Run(fmt.Sprintf("ACC-139 %s, project named %v", name, named), func(t *testing.T) {
				t.Parallel()
				var recorded []*domain.AuditEvent
				people := personStore(c.role, c.projectRole)
				people.AppendAuditEventsFunc = perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
					if event.Action == domain.AuditActionAnomalyConfigUpdated {
						recorded = append(recorded, event)
					}
					return nil
				})
				anomalies := &mockAnomalyService{}
				srv := newUsageTestServerFull(t, usageTestServerOpts{config: personConfig(issuer), store: people, anomalySvc: anomalies})
				r := withoutProject(issuer.token(t, time.Now()), http.MethodPatch, "/v2/organizations/"+c.orgID+"/anomaly-settings", `{"warning_threshold":2,"critical_threshold":3}`)
				if named {
					r.Header.Set("X-Project-Id", sessTestProject)
				}
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, r)

				require.Equal(t, c.want, w.Code, w.Body.String())
				if c.want != http.StatusOK {
					assert.Zero(t, anomalies.setCalls)
					assert.Empty(t, recorded)
					return
				}
				assert.Equal(t, 1, anomalies.setCalls)
				require.Len(t, recorded, 1)
				assert.Equal(t, sessTestProject, recorded[0].ProjectID)
				assert.Equal(t, sessTestUser, recorded[0].ActorID)
			})
		}
	}
}
