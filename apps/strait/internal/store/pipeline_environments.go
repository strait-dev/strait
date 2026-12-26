package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

// ListPipelineEnvironmentIDs lists the distinct environments of the jobs that
// one version of a pipeline can run: the job and compensation job of each of
// its steps, and the same for the sub-pipelines those steps start, in every
// version of them. A job bound to no environment is listed as "". A pipeline
// that runs no job lists nothing. Nothing in another project is read.
//
// A pipeline has no environment of its own. It sits in one environment only
// when this list has one entry.
func (q *Queries) ListPipelineEnvironmentIDs(ctx context.Context, scope ProjectScope, pipelineID string, version int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineEnvironmentIDs")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline environments: %w", err)
	}

	rows, err := q.db.Query(ctx, `
		WITH RECURSIVE reach(version_id, steps) AS (
			SELECT wv.id, wv.definition -> 'steps'
			FROM pipeline_versions wv
			WHERE wv.pipeline_id = $1 AND wv.version = $2 AND wv.project_id = $3
			UNION
			SELECT sub.id, sub.definition -> 'steps'
			FROM reach
			CROSS JOIN LATERAL jsonb_array_elements(reach.steps) s(step)
			JOIN pipeline_versions sub ON sub.pipeline_id = (s.step ->> 'sub_pipeline_id')::uuid AND sub.project_id = $3
		),
		job_ids AS (
			SELECT j.id::uuid AS id
			FROM reach
			CROSS JOIN LATERAL jsonb_array_elements(reach.steps) s(step)
			CROSS JOIN LATERAL (VALUES (s.step ->> 'job_id'), (s.step ->> 'compensation_job_id')) j(id)
			WHERE j.id IS NOT NULL
		)
		SELECT DISTINCT COALESCE(j.environment_id::text, '')
		FROM job_ids JOIN jobs j ON j.id = job_ids.id
		WHERE j.project_id = $3 AND `+liveProject("$3")+`
		ORDER BY 1`, pipelineID, version, projectID)
	if err != nil {
		return nil, fmt.Errorf("list pipeline environments: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list pipeline environments scan: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline environments rows: %w", err)
	}
	return ids, nil
}

// PipelineStart is what may keep a new run of a pipeline from starting.
type PipelineStart struct {
	// ProjectExists is false for a project that does not exist or was deleted.
	ProjectExists bool
	// ProjectSuspended is a project that starts no new work until it is active again.
	ProjectSuspended bool
	// EnvironmentArchived is a job of the pipeline, or of one below it, in an archived environment.
	EnvironmentArchived bool
}

// CheckPipelineStart reports what stands against a new run of one version of a pipeline: whether its
// project is active, and whether a job the version runs, itself or in a sub-pipeline, sits in an
// archived environment.
func (q *Queries) CheckPipelineStart(ctx context.Context, scope ProjectScope, pipelineID string, version int) (start PipelineStart, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CheckPipelineStart")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return PipelineStart{}, fmt.Errorf("check pipeline start: %w", err)
	}
	// The archived environments are read first: a project mostly has none, and then no document is opened.
	err = q.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM projects WHERE id = $1 AND deleted_at IS NULL),
			EXISTS (SELECT 1 FROM projects WHERE id = $1 AND suspended_at IS NOT NULL),
			EXISTS (SELECT 1 FROM environments WHERE project_id = $1 AND archived_at IS NOT NULL) AND EXISTS (
				WITH RECURSIVE reach(pipeline_id, version) AS (
					SELECT $2::uuid, $3::int
					UNION
					SELECT sub.id, sub.version
					FROM reach
					JOIN pipeline_versions v ON v.pipeline_id = reach.pipeline_id AND v.version = reach.version AND v.project_id = $1
					CROSS JOIN LATERAL jsonb_path_query(v.definition, '$.steps[*].sub_pipeline_id') s(id)
					JOIN pipelines sub ON sub.id = NULLIF(s.id #>> '{}', '')::uuid AND sub.project_id = $1
				)
				SELECT 1
				FROM reach
				JOIN pipeline_versions v ON v.pipeline_id = reach.pipeline_id AND v.version = reach.version AND v.project_id = $1
				CROSS JOIN LATERAL jsonb_path_query(v.definition, '$.steps[*].job_id') s(id)
				JOIN jobs j ON j.id = NULLIF(s.id #>> '{}', '')::uuid AND j.project_id = $1
				JOIN environments e ON e.id = j.environment_id AND e.archived_at IS NOT NULL
			)`, projectID, pipelineID, version).Scan(&start.ProjectExists, &start.ProjectSuspended, &start.EnvironmentArchived)
	if err != nil {
		return PipelineStart{}, fmt.Errorf("check pipeline start: %w", err)
	}
	return start, nil
}
