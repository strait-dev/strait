package rest

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The OpenAPI documents mark required what the server refuses without: read_at of a change of the members of an
// organization, and scopes of a new API key. A client generated from them cannot leave these out. expires_in_days
// stays optional, since a project with max_key_lifetime_days gives a key that names none that lifetime.
func TestOpenAPIMarksRequiredWhatTheServerRefusesWithout(t *testing.T) {
	t.Parallel()
	docs := mountedTable(t).buildOpenAPI()
	required := func(t *testing.T, document []byte, schema string) []string {
		t.Helper()
		var doc struct {
			Components struct {
				Schemas map[string]struct {
					Required []string `json:"required"`
				} `json:"schemas"`
			} `json:"components"`
		}
		require.NoError(t, json.Unmarshal(document, &doc))
		s, ok := doc.Components.Schemas[schema]
		require.True(t, ok, "schema %s", schema)
		return s.Required
	}

	assert.Contains(t, required(t, docs.instance.json, "AddOrgMemberRequest"), "read_at")
	assert.Contains(t, required(t, docs.instance.json, "SyncOrgMembersRequest"), "read_at")
	assert.Contains(t, required(t, docs.instance.json, "OrgMembersRead"), "read_at")
	assert.Contains(t, required(t, docs.instance.json, "CreateInstanceAPIKeyRequest"), "scopes")
	assert.Contains(t, required(t, docs.public.json, "CreateAPIKeyRequest"), "scopes")
	assert.NotContains(t, required(t, docs.public.json, "CreateAPIKeyRequest"), "expires_in_days")
}
