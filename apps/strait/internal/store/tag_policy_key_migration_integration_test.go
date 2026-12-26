//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const beforeTagPolicyEmptyValueKey = 121

// Rows an earlier release stored for one tag policy without a value become one row: the newest, which
// holds what was asked for last. Every other policy stays.
func TestTagPolicyEmptyValueKeyMigration_ACC228(t *testing.T) {
	ctx := context.Background()
	pool, connStr := blankDatabase(t)
	require.NoError(t, store.RunMigrations(ctx,
		migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, beforeTagPolicyEmptyValueKey))))

	project, other := uuid.NewString(), uuid.NewString()
	add := func(projectID, user, key string, value any, hoursAgo int, actions ...string) {
		_, err := pool.Exec(ctx, `
			INSERT INTO tag_policies (project_id, resource_type, user_id, tag_key, tag_value, actions, created_at)
			VALUES ($1, 'job', $2, $3, $4, $5, now() - make_interval(hours => $6))`, projectID, user, key, value, actions, hoursAgo)
		require.NoError(t, err)
	}
	add(project, "alice", "team", nil, 1, domain.PermissionJobsRead)
	add(project, "alice", "team", nil, 3, domain.PermissionJobsRead, domain.PermissionJobsWrite)
	add(project, "alice", "team", nil, 2, domain.PermissionJobsWrite)
	add(project, "alice", "team", "billing", 4, domain.PermissionJobsWrite)
	add(project, "alice", "tier", nil, 4, domain.PermissionJobsWrite)
	add(project, "bob", "team", nil, 4, domain.PermissionJobsWrite)
	add(other, "alice", "team", nil, 4, domain.PermissionJobsWrite)

	require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, 124))))

	rows, err := pool.Query(ctx, `
		SELECT CASE WHEN project_id = $1 THEN 'own' ELSE 'other' END || ' ' || user_id || ' ' || tag_key || '='
		       || COALESCE(tag_value, '*') || ' ' || array_to_string(actions, ',')
		FROM tag_policies`, project)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{
		"own alice team=* jobs:read",
		"own alice team=billing jobs:write",
		"own alice tier=* jobs:write",
		"own bob team=* jobs:write",
		"other alice team=* jobs:write",
	}, got)
}
