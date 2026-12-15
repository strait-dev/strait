package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// PipelineVersionRef names one version of a pipeline.
type PipelineVersionRef struct {
	PipelineID string
	Version    int
}

func uniqueIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// GetPipelinesByIDsScoped reads the pipelines of the project that exist among
// ids, keyed by ID. Duplicate, empty and unknown IDs have no entry.
//
//nolint:dupl // the pipeline and job id reads share one query shape and scan adapter.
func (q *Queries) GetPipelinesByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelinesByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipelines by ids: %w", err)
	}
	ids = uniqueIDs(ids)
	pipelines := make(map[string]*domain.Pipeline, len(ids))
	if len(ids) == 0 {
		return pipelines, nil
	}
	rows, err := q.db.Query(ctx, pipelineSelect+`
		WHERE id = ANY($1::uuid[]) AND project_id = $2 AND `+liveProject("$2"), ids, projectID)
	if err != nil {
		return nil, fmt.Errorf("get pipelines by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		pipeline, scanErr := scanPipeline(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get pipelines by ids scan: %w", scanErr)
		}
		pipelines[pipeline.ID] = pipeline
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get pipelines by ids rows: %w", err)
	}
	return pipelines, nil
}

// GetJobsByIDsScoped reads the jobs of the project that exist among ids, keyed
// by ID. Duplicate, empty and unknown IDs have no entry.
//
//nolint:dupl // the pipeline and job id reads share one query shape and scan adapter.
func (q *Queries) GetJobsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	ids = uniqueIDs(ids)
	jobs := make(map[string]*domain.Job, len(ids))
	if len(ids) == 0 {
		return jobs, nil
	}
	rows, err := q.db.Query(ctx, jobSelect+`
		WHERE id = ANY($1::uuid[]) AND project_id = $2 AND `+liveProject("$2"), ids, projectID)
	if err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		job, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get jobs by ids scan: %w", scanErr)
		}
		jobs[job.ID] = job
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get jobs by ids rows: %w", err)
	}
	return jobs, nil
}

// ListStepsByPipelineVersionsScoped reads the steps of several versions of
// pipelines of the project in one statement, keyed by pipeline and version.
//
//nolint:maintidx // one batched document read with per-version scanning.
func (q *Queries) ListStepsByPipelineVersionsScoped(ctx context.Context, scope ProjectScope, refs []PipelineVersionRef) (map[PipelineVersionRef][]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipelineVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list steps by pipeline versions: %w", err)
	}
	unique := make([]PipelineVersionRef, 0, len(refs))
	seen := make(map[PipelineVersionRef]struct{}, len(refs))
	for _, ref := range refs {
		if ref.PipelineID == "" {
			continue
		}
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		unique = append(unique, ref)
	}
	steps := make(map[PipelineVersionRef][]domain.PipelineStep, len(unique))
	if len(unique) == 0 {
		return steps, nil
	}
	pipelineIDs := make([]string, len(unique))
	versions := make([]int, len(unique))
	for i, ref := range unique {
		pipelineIDs[i], versions[i] = ref.PipelineID, ref.Version
		steps[ref] = make([]domain.PipelineStep, 0, 4)
	}
	rows, err := q.db.Query(ctx, `
		SELECT v.pipeline_id, v.version, COALESCE(v.definition -> 'steps', '[]'::jsonb)
		FROM pipeline_versions v
		JOIN unnest($1::uuid[], $2::int[]) AS r(pipeline_id, version)
		  ON v.pipeline_id = r.pipeline_id AND v.version = r.version
		WHERE v.project_id = $3 AND `+liveProject("$3")+`
		ORDER BY v.pipeline_id ASC, v.version ASC`, pipelineIDs, versions, projectID)
	if err != nil {
		return nil, fmt.Errorf("list steps by pipeline versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pipelineID string
		var version int
		var defSteps []domain.PipelineStep
		if scanErr := rows.Scan(&pipelineID, &version, &defSteps); scanErr != nil {
			return nil, fmt.Errorf("list steps by pipeline versions scan: %w", scanErr)
		}
		ref := PipelineVersionRef{PipelineID: pipelineID, Version: version}
		steps[ref] = append(steps[ref], defSteps...)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list steps by pipeline versions rows: %w", err)
	}
	return steps, nil
}

// GetLatestPipelineCanariesScoped reads the newest canary of each named
// pipeline of the project, keyed by pipeline ID.
func (q *Queries) GetLatestPipelineCanariesScoped(ctx context.Context, scope ProjectScope, pipelineIDs []string) (map[string]*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLatestPipelineCanariesScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get latest pipeline canaries: %w", err)
	}
	pipelineIDs = uniqueIDs(pipelineIDs)
	canaries := make(map[string]*domain.CanaryDeployment, len(pipelineIDs))
	if len(pipelineIDs) == 0 {
		return canaries, nil
	}
	rows, err := q.db.Query(ctx, `SELECT DISTINCT ON (c.pipeline_id) `+pipelineCanaryColumns+`
		FROM canary_deployments c
		WHERE c.pipeline_id = ANY($1::uuid[]) AND c.project_id = $2 AND `+liveProject("$2")+`
		ORDER BY c.pipeline_id ASC, c.created_at DESC, c.id DESC`, pipelineIDs, projectID)
	if err != nil {
		return nil, fmt.Errorf("get latest pipeline canaries: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		canary, scanErr := scanPipelineCanary(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get latest pipeline canaries scan: %w", scanErr)
		}
		canaries[canary.PipelineID] = canary
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get latest pipeline canaries rows: %w", err)
	}
	return canaries, nil
}

// GetPipelineRunsByIDs returns the pipeline runs that exist among ids, keyed by
// ID, across every project. Duplicate, empty and unknown IDs have no entry.
func (q *Queries) GetPipelineRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.PipelineRun, error) {
	return q.getPipelineRunsByIDs(ctx, "store.GetPipelineRunsByIDs", "", ids)
}

// GetPipelineRunsByIDsScoped is GetPipelineRunsByIDs for pipeline runs of the
// project. Duplicate, empty and unknown IDs have no entry.
func (q *Queries) GetPipelineRunsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.PipelineRun, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline runs by ids: %w", err)
	}
	return q.getPipelineRunsByIDs(ctx, "store.GetPipelineRunsByIDsScoped", projectID, ids)
}

func (q *Queries) getPipelineRunsByIDs(ctx context.Context, spanName, projectID string, ids []string) (map[string]*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, spanName)
	defer span.End()

	ids = uniqueIDs(ids)
	runs := make(map[string]*domain.PipelineRun, len(ids))
	if len(ids) == 0 {
		return runs, nil
	}
	query := pipelineRunSelect + `
		AND r.id = ANY($1::uuid[])`
	args := []any{ids}
	if projectID != "" {
		query += ` AND r.project_id = $2 AND ` + liveProject("$2")
		args = append(args, projectID)
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get pipeline runs by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get pipeline runs by ids: %w", scanErr)
		}
		runs[run.ID] = run
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get pipeline runs by ids: %w", err)
	}
	return runs, nil
}
