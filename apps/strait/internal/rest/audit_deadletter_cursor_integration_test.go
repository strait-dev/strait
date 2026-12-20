//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestAuditDeadletterCursor(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := testutil.ID("deadletter-cursor")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-deadletter-cursor", Name: "cursor"}))

	for _, cursor := range []string{"abc", "2026-01-02T03:04:05Z|abc", "yesterday|0190c7b2-0000-7000-8000-00000000dead"} {
		t.Run("REST-249 a cursor that cannot be read is refused: "+cursor, func(t *testing.T) {
			rec := api.internal(http.MethodGet, "/v2/instance/audit-dead-letters?cursor="+url.QueryEscape(cursor), projectID, "")

			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		})
	}
}
