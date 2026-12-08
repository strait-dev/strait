package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

// ListWorkflowEnvironmentIDs lists the distinct environments of the jobs that
// one version of a workflow can run: the job and compensation job of each of
// its steps, and the same for the sub-workflows those steps start, in every
// version of them. A job bound to no environment is listed as "". A workflow
// that runs no job lists nothing. Nothing in another project is read.
//
// A workflow has no environment of its own. It sits in one environment only
// when this list has one entry.
func (q *Queries) ListWorkflowEnvironmentIDs(ctx context.Context, scope ProjectScope, workflowID string, version int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowEnvironmentIDs")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow environments: %w", err)
	}

	rows, err := q.db.Query(ctx, `
		WITH RECURSIVE reach(version_id) AS (
			SELECT wv.id
			FROM workflow_versions wv
			WHERE wv.workflow_id = $1 AND wv.version = $2 AND wv.project_id = $3
			UNION
			SELECT sub.id
			FROM reach
			JOIN workflow_version_steps s ON s.workflow_version_id = reach.version_id
			JOIN workflow_versions sub ON sub.workflow_id = s.sub_workflow_id AND sub.project_id = $3
		),
		job_ids AS (
			SELECT s.job_id AS id
			FROM reach JOIN workflow_version_steps s ON s.workflow_version_id = reach.version_id
			WHERE s.job_id IS NOT NULL
			UNION
			SELECT s.compensation_job_id
			FROM reach JOIN workflow_version_steps s ON s.workflow_version_id = reach.version_id
			WHERE s.compensation_job_id IS NOT NULL
		)
		SELECT DISTINCT COALESCE(j.environment_id::text, '')
		FROM job_ids JOIN jobs j ON j.id = job_ids.id
		WHERE j.project_id = $3 AND `+liveProject("$3")+`
		ORDER BY 1`, workflowID, version, projectID)
	if err != nil {
		return nil, fmt.Errorf("list workflow environments: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list workflow environments scan: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow environments rows: %w", err)
	}
	return ids, nil
}
