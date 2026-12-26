package publicid_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// An approver of a step or a route is stored with the UUID it is matched by, and shown with the id that the API gives.
func TestApprover_CrossesTheBorderBothWays_PIPE115(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	for start, prefix := range map[string]domain.IDPrefix{"role:": domain.IDPrefixRole, "apikey:": domain.IDPrefixAPIKey} {
		stored, public := start+id, start+publicid.Encode(prefix, id)
		assert.NotEqual(t, stored, public)
		assert.Equal(t, public, publicid.Approver(stored))
		assert.Equal(t, stored, publicid.StoredApprover(public))
		assert.Equal(t, stored, publicid.StoredApprover(stored), "what is stored already stays")

		wrongKind := start + publicid.Encode(domain.IDPrefixRun, id)
		assert.Equal(t, wrongKind, publicid.StoredApprover(wrongKind), "an id of another kind is not read")
	}
	for _, person := range []string{"user_ana", "ana", "oidc:repo:acme", "role:admin", ""} {
		assert.Equal(t, person, publicid.Approver(person))
		assert.Equal(t, person, publicid.StoredApprover(person))
	}
}
