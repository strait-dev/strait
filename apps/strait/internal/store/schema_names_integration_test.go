//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// schemaPipelineNames are the columns of the pipeline tables that still say "job run" for a run.
// The list only shrinks: a new name uses the v2 word.
var schemaPipelineNames = []string{
	"compensation_runs.job_run_id",
	"pipeline_step_runs.job_run_id",
	"run_waits.job_run_id",
}

func TestSchemaNames(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-058 no table or column name uses a word the glossary avoids", func(t *testing.T) {
		// Workflow is not avoided: since the old graphs became pipelines, it names the code-first
		// workflows only.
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
			WHERE word ~ 'job_run|execut|quota'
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
