//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// DISP-008: what the workers of a project serve of a workflow, as a run of one code version asks before it is
// answered version_gone: a version served now or seen in the last minute may still take the run, and the version
// to move to is one a connected worker has served for a minute, the workflow's current one first.
func TestServedWorkflowVersions_DISP008(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mustClean(t, ctx)
	q := mustStore(t)
	project := mustCreateJob(t, ctx, q, testutil.ID("project-served")).ProjectID
	dev, prod := uuid.NewString(), uuid.NewString()
	for name, id := range map[string]string{"dev": dev, "prod": prod} {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, $3, $3)`, id, project, name)
		require.NoError(t, err)
	}
	workflow, current := uuid.NewString(), uuid.NewString()
	_, err := testDB.Pool.Exec(ctx, `
		WITH f AS (INSERT INTO workflows (id, project_id, slug) VALUES ($1, $3, 'checkout'))
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
		    dispatch_mode, queue_name, protocol_version)
		VALUES ($2, $3, $1, 'v2', sha256('v2'::bytea), 'checkout', 3, 'worker', 'default', '1.0')`, workflow, current, project)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflow, current)
	require.NoError(t, err)

	// worker writes a connected worker of the project that serves workflows in version since a while ago.
	worker := func(id, version string, since time.Duration, change string, workflows ...string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO workers (id, project_id, gateway_id, queues, slots_total, stream_lease_expires_at, code_version,
			    workflow_slugs, code_version_since, last_seen_at)
			VALUES ($1, $2, 'gw', '{default}', 4, now() + interval '1 hour', $3, $4, now() - $5::interval, now())`,
			id, project, version, workflows, since.String())
		require.NoError(t, err)
		if change != "" {
			_, err = testDB.Pool.Exec(ctx, `UPDATE workers SET `+change+` WHERE id = $1 AND project_id = $2`, id, project)
			require.NoError(t, err)
		}
	}
	worker("old", "v1", 10*time.Minute, "", "checkout")
	worker("new", "v2", 5*time.Minute, "", "checkout")
	worker("left", "v3", 10*time.Minute, "status = 'offline', last_seen_at = now() - interval '10 seconds'", "checkout")
	worker("gone", "v4", 10*time.Minute, "status = 'offline', last_seen_at = now() - interval '5 minutes'", "checkout")
	worker("fresh", "v9", 10*time.Second, "", "refund")
	worker("in-dev", "v1", 10*time.Minute, "environment_id = '"+dev+"'", "invoice")

	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	cutoff := time.Now().Add(-time.Minute)
	served := func(env, workflow, version string) store.WorkflowServed {
		t.Helper()
		got, err := q.ServedWorkflowVersions(ctx, scope, env, workflow, version, cutoff)
		require.NoError(t, err)
		return got
	}

	assert.Equal(t, store.WorkflowServed{Served: true, Seen: true, Any: true, Other: "v2"}, served("", "checkout", "v1"),
		"a connected worker serves the version")
	assert.Equal(t, store.WorkflowServed{Seen: true, Any: true, Other: "v2"}, served("", "checkout", "v3"),
		"a worker of the version left a moment ago: it may come back")
	assert.Equal(t, store.WorkflowServed{Any: true, Other: "v2"}, served("", "checkout", "v4"),
		"gone for a minute: the current version is the one to move to")
	assert.Equal(t, store.WorkflowServed{Any: true}, served("", "refund", "v8"),
		"the other version has not been served for a minute yet")
	assert.Equal(t, store.WorkflowServed{}, served("", "nothing", "v1"), "no worker of the workflow")
	assert.Equal(t, store.WorkflowServed{}, served(prod, "invoice", "v2"), "a worker of another environment does not count")
	assert.Equal(t, store.WorkflowServed{Any: true, Other: "v1"}, served(dev, "invoice", "v2"))
}
