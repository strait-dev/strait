//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The names that permissions had before the migration permission_names, what each became and what the built-in roles held. They are
// written out here because the product no longer knows them: the migrations have to go on reading them.
var oldPermissions = []string{
	"jobs:read", "jobs:write", "jobs:trigger", "runs:read", "runs:write",
	"pipelines:read", "pipelines:write", "pipelines:trigger", "workflows:read", "workflows:write",
	"workflows:trigger", "secrets:read", "secrets:write", "webhooks:read", "webhooks:write",
	"api-keys:manage", "rbac:manage", "stats:read", "projects:read", "projects:write",
	"projects:manage", "workers:connect", "dlq:read", "dlq:replay", "dlq:purge",
}

// oldPermissionNames is what an old name became. One that is not here stayed as it was. jobs:write gave no
// log-drains:write, because a log drain sends all the data of a project to an address.
var oldPermissionNames = map[string][]string{
	"jobs:read": {
		domain.PermissionJobsRead, domain.PermissionSchedulesRead, domain.PermissionEventsRead, domain.PermissionEnvironmentsRead,
		domain.PermissionNotificationsRead, domain.PermissionLogDrainsRead, domain.PermissionWorkersRead,
	},
	"jobs:write": {
		domain.PermissionJobsWrite, domain.PermissionSchedulesWrite, domain.PermissionEventsWrite, domain.PermissionEnvironmentsWrite,
		domain.PermissionNotificationsWrite, domain.PermissionWorkersWrite,
	},
	"jobs:trigger":      {domain.PermissionJobsTrigger, domain.PermissionEventsSend},
	"pipelines:read":    {domain.PermissionPipelinesRead, domain.PermissionApprovalsRead, domain.PermissionDeploymentsRead},
	"pipelines:write":   {domain.PermissionPipelinesWrite, domain.PermissionApprovalsDecide, domain.PermissionDeploymentsWrite},
	"pipelines:trigger": {domain.PermissionPipelinesTrigger, domain.PermissionEventsSend},
	"runs:read":         {domain.PermissionRunsRead, domain.PermissionDeadLettersRead},
	"dlq:read":          {domain.PermissionDeadLettersRead},
	"dlq:replay":        {domain.PermissionDeadLettersReplay},
	"dlq:purge":         {domain.PermissionDeadLettersPurge},
	"projects:read":     {domain.PermissionProjectsRead, domain.PermissionUsageRead},
	"projects:manage":   {domain.PermissionProjectsManage, domain.PermissionUsageWrite},
	"projects:write":    {},
	"rbac:manage":       {domain.PermissionRBACManage, domain.PermissionAuditRead},
}

var oldRolePermissions = map[string][]string{
	"admin": {"*"},
	"operator": {
		"jobs:read", "jobs:write", "jobs:trigger",
		"runs:read", "runs:write",
		"pipelines:read", "pipelines:write", "pipelines:trigger",
		"workflows:read", "workflows:write", "workflows:trigger",
		"secrets:read", "stats:read",
		"projects:read", "projects:write",
		"dlq:read", "dlq:replay",
	},
	"viewer": {
		"jobs:read", "runs:read", "pipelines:read", "workflows:read", "stats:read",
		"projects:read", "dlq:read",
	},
	"triggerer": {
		"jobs:read", "jobs:trigger",
		"runs:read",
		"pipelines:read", "pipelines:trigger",
		"workflows:read", "workflows:trigger",
		"projects:read",
	},
}

// renamed is a list of old names as the migration has to leave it: each new name once, in the order of the list.
func renamed(old []string) []string {
	names := make([]string, 0, len(old))
	for _, name := range old {
		next, ok := oldPermissionNames[name]
		if !ok {
			next = []string{name}
		}
		for _, n := range next {
			if !slices.Contains(names, n) {
				names = append(names, n)
			}
		}
	}
	return names
}

// What a project stored with the old permission names gets the new ones, and a built-in role the permissions the
// routes ask for.
func TestREST570_StoredPermissionsGetTheNewNames(t *testing.T) {
	ctx := context.Background()
	pool, connStr := blankDatabase(t)
	version, _ := testutil.MigrationNamed(t, "permission_names")
	require.NoError(t, store.RunMigrations(ctx,
		migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, version-1))))

	project := uuid.NewString()
	// Each old name alone, all of them, the wildcard and nothing.
	lists := [][]string{oldPermissions, {domain.PermissionAll}, {}}
	for _, name := range oldPermissions {
		lists = append(lists, []string{name})
	}
	type holder struct {
		table, column, insert string
	}
	holders := []holder{
		{"project_roles", "permissions", `INSERT INTO project_roles (id, project_id, name, permissions) VALUES ($1, $2, $1::uuid::text, $3)`},
		{"api_keys", "scopes", `INSERT INTO api_keys (id, project_id, name, key_hash, key_prefix, scopes) VALUES ($1, $2, 'k', $1::uuid::text, 'p', $3)`},
		{"resource_policies", "actions", `INSERT INTO resource_policies (id, project_id, resource_type, resource_id, user_id, actions) VALUES ($1, $2, 'job', $1::uuid::text, 'u', $3)`},
		{"tag_policies", "actions", `INSERT INTO tag_policies (id, project_id, resource_type, user_id, tag_key, actions) VALUES ($1, $2, 'job', 'u', $1::uuid::text, $3)`},
		{"cli_device_codes", "scopes", `INSERT INTO cli_device_codes (id, project_id, device_code, user_code, scopes, expires_at) VALUES ($1, $2, $1::uuid::text, $1::uuid::text, $3, now())`},
		{"oidc_claim_mappings", "scopes", `INSERT INTO oidc_claim_mappings (id, project_id, claim_name, claim_value, role_id, scopes)
			SELECT $1, $2, 'sub', $1::uuid::text, id, $3 FROM project_roles WHERE project_id = $2 AND is_system`},
	}
	var system string
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO project_roles (project_id, name, permissions, is_system) VALUES ($1, 'operator', $2, true) RETURNING id::text`,
		project, oldRolePermissions["operator"]).Scan(&system))

	type stored struct {
		holder

		id  string
		old []string
	}
	var rows []stored
	for _, h := range holders {
		for _, old := range lists {
			row := stored{holder: h, id: uuid.NewString(), old: old}
			_, err := pool.Exec(ctx, h.insert, row.id, project, old)
			require.NoError(t, err, h.table)
			rows = append(rows, row)
		}
	}
	read := func(table, column, id string) []string {
		var names []string
		require.NoError(t, pool.QueryRow(ctx, `SELECT `+column+` FROM `+table+` WHERE id = $1`, id).Scan(&names))
		return names
	}

	require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, version))))
	for _, row := range rows {
		want := renamed(row.old)
		if row.table == "oidc_claim_mappings" && len(want) == 0 {
			// An empty list would give all that the role has.
			want = row.old
		}
		assert.Equal(t, want, read(row.table, row.column, row.id), "%s %v", row.table, row.old)
	}
	assert.Equal(t, domain.BuiltInRolePermissions["operator"], read("project_roles", "permissions", system))

	_, err := pool.Exec(ctx, testutil.MigrationSQL(t, "permission_names", "down"))
	require.NoError(t, err)
	assert.Equal(t, oldRolePermissions["operator"], read("project_roles", "permissions", system))
	for _, row := range rows {
		back := read(row.table, row.column, row.id)
		assert.Subset(t, row.old, back, "%s: the way back gives no name that was not there", row.table)
		if len(row.old) == 1 && row.old[0] != "projects:write" {
			assert.Equal(t, row.old, back)
		}
	}
}

// The built-in roles of the projects that exist get the names that the routes ask for, and the old ones on the way
// back. A role that a customer made under one of those names is theirs and keeps what it gave.
func TestREST570_TheBuiltInRolesGetTheNewNames(t *testing.T) {
	ctx := context.Background()
	pool, connStr := blankDatabase(t)
	version, _ := testutil.MigrationNamed(t, "permission_names")
	require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, version-1))))
	seed := func(project, name string, permissions []string, isSystem bool) {
		_, err := pool.Exec(ctx, `INSERT INTO project_roles (project_id, name, permissions, is_system) VALUES ($1, $2, $3, $4)`,
			project, name, permissions, isSystem)
		require.NoError(t, err)
	}
	project, custom := uuid.NewString(), uuid.NewString()
	for name, permissions := range oldRolePermissions {
		seed(project, name, permissions, true)
	}
	seed(custom, "operator", []string{domain.PermissionJobsRead}, false)
	held := func(project, name string) (permissions []string) {
		require.NoError(t, pool.QueryRow(ctx, `SELECT permissions FROM project_roles WHERE project_id = $1 AND name = $2`, project, name).Scan(&permissions))
		return permissions
	}

	require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, version))))
	for name, want := range domain.BuiltInRolePermissions {
		assert.Equal(t, want, held(project, name), name)
	}
	assert.Equal(t, renamed([]string{domain.PermissionJobsRead}), held(custom, "operator"), "it gets the new names of what it had, and nothing more")

	_, err := pool.Exec(ctx, testutil.MigrationSQL(t, "permission_names", "down"))
	require.NoError(t, err)
	for name, want := range oldRolePermissions {
		assert.Equal(t, want, held(project, name), name)
	}
}
