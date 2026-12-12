//go:build loadtest && integration

package loadtest

import (
	"fmt"
	"sync/atomic"
	"testing"

	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/testutil"
)

func TestRBAC_CreateRole(t *testing.T) {
	newProject(t)

	tgt := newTargeter("POST", "/v1/roles", func() []byte {
		return fmt.Appendf(nil,
			`{"name":"load-role-%s","description":"load test role","permissions":["jobs:read","runs:read","stats:read"]}`,
			newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-role", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-role", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "create-role", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_ListRoles(t *testing.T) {
	newProject(t)
	for range 10 {
		seedRole(t)
	}

	tgt := newTargeter("GET", "/v1/roles", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-roles", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-roles", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-roles", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_GetRole(t *testing.T) {
	newProject(t)
	roleID := seedRole(t)

	tgt := newTargeter("GET", "/v1/roles/"+roleID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-role", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-role", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-role", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_UpdateRole(t *testing.T) {
	newProject(t)
	roleID := seedRole(t)

	var counter atomic.Int64
	tgt := newTargeter("PATCH", "/v1/roles/"+roleID, func() []byte {
		n := counter.Add(1)
		return fmt.Appendf(nil, `{"name":"role-%d","description":"updated role description %d","permissions":["jobs:read","runs:read"]}`, n, n)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "update-role", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "update-role", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "update-role", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_DeleteRole(t *testing.T) {
	newProject(t)

	roleIDs := make([]string, baselineRequests())
	for i := range roleIDs {
		roleIDs[i] = seedRole(t)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(roleIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/roles/" + roleIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "delete-role", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_AssignMember(t *testing.T) {
	newProject(t)
	roleID := seedRole(t)
	userIDs := seedOrgMembers(t, baselineRequests())

	var next atomic.Int64
	tgt := newTargeter("POST", "/v1/members", func() []byte {
		userID := userIDs[next.Add(1)%int64(len(userIDs))]
		return fmt.Appendf(nil, `{"user_id":"%s","role_id":"%s"}`, userID, roleID)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "assign-member", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "assign-member", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_ListMembers(t *testing.T) {
	newProject(t)
	for range 15 {
		seedMember(t)
	}

	tgt := newTargeter("GET", "/v1/members", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-members", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-members", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-members", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_RemoveMember(t *testing.T) {
	newProject(t)

	roleID := seedRole(t)
	userIDs := make([]string, baselineRequests())
	for i := range userIDs {
		userIDs[i] = assignMember(t, roleID)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(userIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/members/" + userIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "remove-member", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_CreateAPIKey(t *testing.T) {
	projectID := newProject(t)

	tgt := newTargeter("POST", "/v1/api-keys/", func() []byte {
		return fmt.Appendf(nil,
			`{"project_id":"%s","name":"load-key-%s","scopes":["jobs:read","runs:read"],"expires_in_days":30}`,
			projectID, newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-api-key", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-api-key", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_ListAPIKeys(t *testing.T) {
	projectID := newProject(t)
	for range 10 {
		seedAPIKey(t, projectID, []string{"jobs:read"})
	}

	tgt := newTargeter("GET", "/v1/api-keys/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-api-keys", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-api-keys", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_RotateAPIKey(t *testing.T) {
	projectID := newProject(t)
	// A key is rotated once, so each request gets its own.
	keyIDs := make([]string, baselineRequests())
	for i := range keyIDs {
		keyIDs[i], _ = seedAPIKey(t, projectID, []string{"jobs:read"})
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v1/api-keys/" + keyIDs[i%int64(len(keyIDs))] + "/rotate"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "rotate-api-key", tgt)
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_RevokeAPIKey(t *testing.T) {
	projectID := newProject(t)

	keyIDs := make([]string, baselineRequests())
	for i := range keyIDs {
		keyIDs[i], _ = seedAPIKey(t, projectID, []string{"jobs:read"})
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(keyIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/api-keys/" + keyIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "revoke-api-key", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_ListAuditEvents(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)
	for range 10 {
		seedRole(t)
	}

	tgt := newTargeter("GET", "/v1/audit-events", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-audit-events", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-audit-events", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-audit-events", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_SeedSystemRoles(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("POST", "/v1/seed-roles", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "seed-roles", tgt)
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_CreateResourcePolicy(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("POST", "/v1/resource-policies", func() []byte {
		return fmt.Appendf(nil,
			`{"project_id":"%s","resource_type":"job","resource_id":"%s","user_id":"user-%s","actions":["jobs:read"]}`,
			projectID, newID(), newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-resource-policy", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-resource-policy", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_ListResourcePolicies(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("GET", "/v1/resource-policies?resource_type=job&resource_id="+testutil.ID("job-test"), nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-resource-policies", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-resource-policies", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_CreateTagPolicy(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("POST", "/v1/tag-policies", func() []byte {
		return fmt.Appendf(nil,
			`{"project_id":"%s","resource_type":"job","user_id":"user-%s","tag_key":"env","tag_value":"prod-%s","actions":["jobs:read"]}`,
			projectID, newID(), newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-tag-policy", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-tag-policy", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_ListTagPolicies(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("GET", "/v1/tag-policies", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-tag-policies", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-tag-policies", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_BulkAssignMembers(t *testing.T) {
	newProject(t)
	roleID := seedRole(t)
	userIDs := seedOrgMembers(t, baselineRequests())

	var next atomic.Int64
	tgt := newTargeter("POST", "/v1/members/bulk", func() []byte {
		n := next.Add(2)
		return fmt.Appendf(nil,
			`{"items":[{"user_id":"%s","role_id":"%s"},{"user_id":"%s","role_id":"%s"}]}`,
			userIDs[n%int64(len(userIDs))], roleID, userIDs[(n+1)%int64(len(userIDs))], roleID,
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "bulk-assign-members", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "bulk-assign-members", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestRBAC_APIKeyAuth(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)
	_, rawKey := seedAPIKey(t, projectID, []string{"jobs:read", "runs:read"})

	tgt := newBearerTargeter("GET", "/v1/jobs/?project_id="+projectID, rawKey, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "api-key-auth", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "api-key-auth", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "api-key-auth", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}
