//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// schemaPipelineNames are the tables and columns that still say "workflow" for
// what the glossary calls a pipeline, and the columns of those tables that say
// "job run" for a run. P5 rebuilds the pipeline tables and renames them to
// pipeline_*, so the list only shrinks: a new name uses the v2 word.
var schemaPipelineNames = []string{
	"canary_deployments.workflow_id",
	"compensation_runs.job_run_id",
	"compensation_runs.workflow_run_id",
	"event_triggers.job_run_id",
	"event_triggers.workflow_run_id",
	"event_triggers.workflow_step_run_id",
	"job_versions.on_complete_trigger_workflow",
	"job_versions.on_failure_trigger_workflow",
	"jobs.on_complete_trigger_workflow",
	"jobs.on_failure_trigger_workflow",
	"runs.workflow_step_run_id",
	"webhook_deliveries.workflow_run_id",
	"workflow_dead_letters",
	"workflow_dead_letters.workflow_run_id",
	"workflow_policies",
	"workflow_run_labels",
	"workflow_run_labels.workflow_run_id",
	"workflow_runs",
	"workflow_runs.parent_workflow_run_id",
	"workflow_runs.workflow_id",
	"workflow_runs.workflow_snapshot_id",
	"workflow_runs.workflow_version",
	"workflow_runs.workflow_version_id",
	"workflow_simulations",
	"workflow_simulations.workflow_id",
	"workflow_snapshots",
	"workflow_snapshots.workflow_id",
	"workflow_step_approvals",
	"workflow_step_approvals.workflow_run_id",
	"workflow_step_approvals.workflow_step_run_id",
	"workflow_step_decisions",
	"workflow_step_decisions.workflow_run_id",
	"workflow_step_runs",
	"workflow_step_runs.job_run_id",
	"workflow_step_runs.workflow_run_id",
	"workflow_step_runs.workflow_step_id",
	"workflow_steps",
	"workflow_steps.sub_workflow_id",
	"workflow_steps.workflow_id",
	"workflow_version_steps",
	"workflow_version_steps.sub_workflow_id",
	"workflow_version_steps.workflow_step_id",
	"workflow_version_steps.workflow_version_id",
	"workflow_versions",
	"workflow_versions.workflow_id",
	"workflows",
}

func TestSchemaNames(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-058 no table or column name uses a word the glossary avoids", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			WITH names AS (
				SELECT c.relname AS name, c.relname AS word
				FROM pg_class c
				WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'm')
				  AND NOT c.relispartition
				UNION ALL
				SELECT c.relname || '.' || a.attname, a.attname
				FROM pg_class c
				JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
				WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'm')
				  AND NOT c.relispartition
			)
			SELECT name FROM names
			WHERE word ~ 'job_run|execut|workflow|quota'
			ORDER BY name COLLATE "C"`)
		require.NoError(t, err)
		defer rows.Close()

		var names []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			names = append(names, name)
		}
		require.NoError(t, rows.Err())
		testutil.AssertEqual(t, names, schemaPipelineNames)
	})
}
