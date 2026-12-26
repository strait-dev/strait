package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestOrganizationKeyProjects(t *testing.T) {
	t.Parallel()
	orgKey := func() *APIStoreMock {
		return orgKeyProjectStore("org-1", "", domain.PermissionProjectsRead, domain.PermissionProjectsManage)
	}

	t.Run("PROJ-008 an organization key gets a sibling project", func(t *testing.T) {
		t.Parallel()
		w := orgKeyCall(t, orgKey(), http.MethodGet, "/v2/projects/"+orgKeySibling)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), orgKeySibling)
	})

	t.Run("PROJ-008 an organization key lists its organization", func(t *testing.T) {
		t.Parallel()
		w := orgKeyCall(t, orgKey(), http.MethodGet, "/v2/projects/?organization_id=org-1")

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), orgKeySibling)
	})

	t.Run("PROJ-008 an organization key deletes no other project", func(t *testing.T) {
		t.Parallel()
		ms := orgKey()

		w := orgKeyCall(t, ms, http.MethodDelete, "/v2/projects/"+orgKeySibling)

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
		assert.Empty(t, ms.DeleteProjectCalls())
	})

	t.Run("ACC-139 another organization stays closed", func(t *testing.T) {
		t.Parallel()
		for _, path := range []string{"/v2/projects/" + orgKeyForeign, "/v2/projects/?organization_id=org-2"} {
			ms := orgKey()

			w := orgKeyCall(t, ms, http.MethodGet, path)

			assert.Equal(t, http.StatusForbidden, w.Code, "%s: %s", path, w.Body.String())
			assert.Empty(t, ms.ListProjectsByOrgCalls(), path)
		}
	})

	t.Run("PROJ-008 a key without projects:read, without an organization, or bound to an environment stays in its project", func(t *testing.T) {
		t.Parallel()
		for name, ms := range map[string]func() *APIStoreMock{
			"no permission":   func() *APIStoreMock { return orgKeyProjectStore("org-1", "", domain.PermissionJobsRead) },
			"project key":     func() *APIStoreMock { return orgKeyProjectStore("", "", domain.PermissionProjectsRead) },
			"environment key": func() *APIStoreMock { return orgKeyProjectStore("org-1", "env-a", domain.PermissionProjectsRead) },
		} {
			for _, path := range []string{"/v2/projects/" + orgKeySibling, "/v2/projects/?organization_id=org-1"} {
				stub := ms()

				w := orgKeyCall(t, stub, http.MethodGet, path)

				assert.Equal(t, http.StatusForbidden, w.Code, "%s %s: %s", name, path, w.Body.String())
				assert.Empty(t, stub.ListProjectsByOrgCalls(), name)
			}
		}
	})
}
