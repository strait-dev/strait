//go:build integration

package rest

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The member list of an organization is sent by another service, so a list that was read before a removal can arrive
// after it, or be sent twice. It must not give a removed owner their rights back.
func TestSecurityP7_ALateMemberSyncDoesNotBringBackARemovedOwner(t *testing.T) {
	api := newAppRoleAPI(t)
	p := newRoleProject(t, api, "late-sync", "owners")
	asPerson := signIn(t, api)
	const members = "/v2/instance/organizations/org-late-sync/members"
	readAt := time.Now().UTC()
	list := `{"read_at":"` + readAt.Format(time.RFC3339Nano) + `","members":[{"user_id":"boss","role":"owner"},{"user_id":"target","role":"owner"}]}`
	removal := `{"read_at":"` + readAt.Add(time.Second).Format(time.RFC3339Nano) + `"}`
	grant := `{"role_id":"` + p.owners + `"}`

	first := api.internal(http.MethodPut, members, "", list)
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	require.Equal(t, http.StatusOK, asPerson(p, "target", http.MethodGet, "/v2/members", "").Code)

	removed := api.internal(http.MethodDelete, members+"/target", "", removal)
	require.Equal(t, http.StatusNoContent, removed.Code, removed.Body.String())
	refused := asPerson(p, "target", http.MethodPost, "/v2/members/self-grant", grant)
	require.Equal(t, http.StatusForbidden, refused.Code, "a removed owner is refused: %s", refused.Body.String())

	late := api.internal(http.MethodPut, members, "", list)
	require.Equal(t, http.StatusConflict, late.Code, late.Body.String())

	back := asPerson(p, "target", http.MethodPost, "/v2/members/self-grant", grant)
	assert.Equal(t, http.StatusForbidden, back.Code, "the removed owner made themselves an admin again: %s", back.Body.String())
	read := asPerson(p, "target", http.MethodGet, "/v2/members", "")
	assert.Equal(t, http.StatusForbidden, read.Code, "with the session they had before the removal")
}
