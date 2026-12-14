package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

func pipelineVersionSnapshotID(pipelineID string, version int) string {
	return fmt.Sprintf("%s:v%d", pipelineID, version)
}

//nolint:maintidx // The version row and its steps are written together.
func (q *Queries) CreatePipelineVersionSnapshot(ctx context.Context, pipelineID string, version int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineVersionSnapshot")
	defer span.End()

	versionID := pipelineVersionSnapshotID(pipelineID, version)

	insertVersion := `
		INSERT INTO pipeline_versions (
			id, pipeline_id, version, project_id, name, slug, description, enabled,
			timeout_secs, max_concurrent_runs, max_parallel_steps, cron, cron_timezone, skip_if_running, undo_on_failure,
			version_id, created_by, updated_by, environment_id
		)
		SELECT $1, id, version, project_id, name, slug, description, enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps, cron, cron_timezone, skip_if_running, undo_on_failure,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''), environment_id
		FROM pipelines
		WHERE id = $2 AND version = $3
		ON CONFLICT (pipeline_id, version)
		DO UPDATE SET
			project_id = EXCLUDED.project_id,
			name = EXCLUDED.name,
			slug = EXCLUDED.slug,
			description = EXCLUDED.description,
			enabled = EXCLUDED.enabled,
			timeout_secs = EXCLUDED.timeout_secs,
			max_concurrent_runs = EXCLUDED.max_concurrent_runs,
			max_parallel_steps = EXCLUDED.max_parallel_steps,
			cron = EXCLUDED.cron,
			cron_timezone = EXCLUDED.cron_timezone,
			skip_if_running = EXCLUDED.skip_if_running,
			undo_on_failure = EXCLUDED.undo_on_failure,
			version_id = EXCLUDED.version_id,
			created_by = EXCLUDED.created_by,
			updated_by = EXCLUDED.updated_by`

	tag, err := q.db.Exec(ctx, insertVersion, versionID, pipelineID, version)
	if err != nil {
		return fmt.Errorf("insert pipeline version snapshot: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrPipelineNotFound
	}

	if _, err := q.db.Exec(ctx, `DELETE FROM pipeline_version_steps WHERE pipeline_version_id = $1`, versionID); err != nil {
		return fmt.Errorf("clear pipeline version steps: %w", err)
	}

	insertSteps := `
		INSERT INTO pipeline_version_steps (
			id, pipeline_version_id, job_id, step_ref, depends_on, condition, on_failure, payload,
			step_type, approval_timeout_secs, approval_approvers,
			retry_max_attempts, retry_backoff, retry_initial_delay_secs, retry_max_delay_secs,
			timeout_secs_override, output_transform,
			sub_pipeline_id, max_nesting_depth,
			event_key, event_timeout_secs, event_notify_url, sleep_duration_secs, event_emit_key,
			concurrency_key, resource_class,
			cost_gate_threshold_microusd, cost_gate_timeout_secs, cost_gate_default_action,
			expected_duration_secs, stage_notifications,
			compensation_job_id, compensation_timeout_secs,
			pipeline_step_id, event_filter_expr
		)
		SELECT
			$1 || ':' || step_ref,
			$1,
			job_id,
			step_ref,
			depends_on,
			condition,
			on_failure,
			payload,
			step_type,
			approval_timeout_secs,
			approval_approvers,
			retry_max_attempts,
			retry_backoff,
			retry_initial_delay_secs,
			retry_max_delay_secs,
			timeout_secs_override,
			output_transform,
			sub_pipeline_id,
			max_nesting_depth,
			event_key,
			event_timeout_secs,
			event_notify_url,
			sleep_duration_secs,
			event_emit_key,
			concurrency_key,
			resource_class,
			cost_gate_threshold_microusd,
			cost_gate_timeout_secs,
			cost_gate_default_action,
			expected_duration_secs,
			stage_notifications,
			compensation_job_id,
			compensation_timeout_secs,
			id,
			event_filter_expr
		FROM pipeline_steps
		WHERE pipeline_id = $2`

	if _, err := q.db.Exec(ctx, insertSteps, versionID, pipelineID); err != nil {
		return fmt.Errorf("insert pipeline version steps snapshot: %w", err)
	}

	return nil
}

// ListStepsByPipelineVersion returns the steps one version holds, under the ids
// that version's step runs name. It reads the snapshot alone: editing the
// pipeline replaces the live step rows, which a pinned run never sees.
func (q *Queries) ListStepsByPipelineVersion(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipelineVersion")
	defer span.End()

	return q.listStepsByPipelineVersion(ctx, pipelineID, version, "")
}

// ListStepsByPipelineVersionScoped is ListStepsByPipelineVersion for a version of a pipeline of
// the project.
func (q *Queries) ListStepsByPipelineVersionScoped(ctx context.Context, scope ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipelineVersionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list steps by pipeline version: %w", err)
	}
	return q.listStepsByPipelineVersion(ctx, pipelineID, version, projectID)
}

// listStepsByPipelineVersion lists the steps of one version. A projectID holds the version to that
// project.
func (q *Queries) listStepsByPipelineVersion(ctx context.Context, pipelineID string, version int, projectID string) ([]domain.PipelineStep, error) {
	within := ""
	args := []any{pipelineID, version}
	if projectID != "" {
		within = " AND wv.project_id = $3 AND " + liveProject("$3")
		args = append(args, projectID)
	}
	query := `
		SELECT
			wvs.pipeline_step_id,
			wv.pipeline_id,
			wvs.job_id,
			wvs.step_ref,
			wvs.depends_on,
			wvs.condition,
			wvs.on_failure,
			wvs.payload,
			wvs.step_type,
			wvs.approval_timeout_secs,
			wvs.approval_approvers,
			wvs.retry_max_attempts,
			wvs.retry_backoff,
			wvs.retry_initial_delay_secs,
			wvs.retry_max_delay_secs,
			wvs.timeout_secs_override,
			wvs.output_transform,
			wvs.sub_pipeline_id,
			wvs.max_nesting_depth,
			wvs.event_key,
			wvs.event_timeout_secs,
			wvs.event_notify_url,
			wvs.event_filter_expr,
			wvs.sleep_duration_secs,
			wvs.event_emit_key,
			wvs.concurrency_key,
			wvs.resource_class,
			wvs.cost_gate_threshold_microusd,
			wvs.cost_gate_timeout_secs,
			wvs.cost_gate_default_action,
			wvs.expected_duration_secs,
			wvs.stage_notifications,
			wvs.compensation_job_id,
			wvs.compensation_timeout_secs,
			wvs.created_at
		FROM pipeline_version_steps wvs
		JOIN pipeline_versions wv ON wv.id = wvs.pipeline_version_id
		WHERE wv.pipeline_id = $1 AND wv.version = $2` + within + `
		ORDER BY wvs.created_at ASC`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list steps by pipeline version: %w", err)
	}
	defer rows.Close()

	steps := make([]domain.PipelineStep, 0, 16)
	for rows.Next() {
		step, scanErr := scanPipelineStep(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list steps by pipeline version scan: %w", scanErr)
		}
		steps = append(steps, *step)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list steps by pipeline version rows: %w", err)
	}

	return steps, nil
}

func (q *Queries) CountRunningPipelineRuns(ctx context.Context, pipelineID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunningPipelineRuns")
	defer span.End()

	return q.countRunningPipelineRuns(ctx, pipelineID, "")
}

// CountRunningPipelineRunsScoped is CountRunningPipelineRuns for a pipeline of the project.
func (q *Queries) CountRunningPipelineRunsScoped(ctx context.Context, scope ProjectScope, pipelineID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunningPipelineRunsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("count running pipeline runs: %w", err)
	}
	return q.countRunningPipelineRuns(ctx, pipelineID, projectID)
}

// countRunningPipelineRuns counts the running runs of a pipeline. A projectID holds them to that
// project.
func (q *Queries) countRunningPipelineRuns(ctx context.Context, pipelineID, projectID string) (int, error) {
	args := sqlArgs{pipelineID}
	query := `SELECT COUNT(*) FROM runs WHERE kind = 'pipeline' AND definition_id = $1 AND index_state = 'pipeline_running'`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}
	var count int
	err := q.db.QueryRow(ctx, query, args...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count running pipeline runs: %w", err)
	}

	return count, nil
}

// ListPipelineVersions returns version snapshots for a pipeline, newest first.
func (q *Queries) ListPipelineVersions(ctx context.Context, pipelineID string, limit int) ([]domain.PipelineVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineVersions")
	defer span.End()

	return q.listPipelineVersions(ctx, pipelineID, limit, "")
}

// ListPipelineVersionsScoped is ListPipelineVersions for a pipeline of the project.
func (q *Queries) ListPipelineVersionsScoped(ctx context.Context, scope ProjectScope, pipelineID string, limit int) ([]domain.PipelineVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline versions: %w", err)
	}
	return q.listPipelineVersions(ctx, pipelineID, limit, projectID)
}

// listPipelineVersions lists the versions of a pipeline. A projectID holds them to that project.
func (q *Queries) listPipelineVersions(ctx context.Context, pipelineID string, limit int, projectID string) ([]domain.PipelineVersion, error) {
	within := ""
	args := []any{pipelineID, limit}
	if projectID != "" {
		within = " AND project_id = $3 AND " + liveProject("$3")
		args = append(args, projectID)
	}
	query := `
		SELECT id, pipeline_id, version, project_id, name, slug,
		       COALESCE(description, ''), enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps,
		       COALESCE(cron, ''), COALESCE(cron_timezone, ''), skip_if_running, undo_on_failure,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''),
		       created_at
		FROM pipeline_versions
		WHERE pipeline_id = $1` + within + `
		ORDER BY version DESC
		LIMIT $2`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline versions: %w", err)
	}
	defer rows.Close()

	versions := make([]domain.PipelineVersion, 0, limit)
	for rows.Next() {
		var v domain.PipelineVersion
		if err := rows.Scan(
			&v.ID, &v.PipelineID, &v.Version, &v.ProjectID, &v.Name, &v.Slug,
			&v.Description, &v.Enabled, &v.TimeoutSecs, &v.MaxConcurrentRuns,
			&v.MaxParallelSteps, &v.Cron, &v.CronTimezone, &v.SkipIfRunning, &v.UndoOnFailure,
			&v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan pipeline version: %w", err)
		}
		versions = append(versions, v)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline versions rows: %w", err)
	}
	return versions, nil
}

// GetPipelineVersion retrieves a pipeline version snapshot by version number.
func (q *Queries) GetPipelineVersion(ctx context.Context, pipelineID string, version int) (*domain.PipelineVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineVersion")
	defer span.End()

	return q.getPipelineVersion(ctx, pipelineID, version, "")
}

// GetPipelineVersionScoped is GetPipelineVersion for a version of a pipeline of the project.
func (q *Queries) GetPipelineVersionScoped(ctx context.Context, scope ProjectScope, pipelineID string, version int) (*domain.PipelineVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineVersionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline version: %w", err)
	}
	return q.getPipelineVersion(ctx, pipelineID, version, projectID)
}

// getPipelineVersion reads one version. A projectID holds it to that project.
func (q *Queries) getPipelineVersion(ctx context.Context, pipelineID string, version int, projectID string) (*domain.PipelineVersion, error) {
	args := sqlArgs{pipelineID, version}
	query := `
		SELECT id, pipeline_id, version, project_id, name, slug,
		       COALESCE(description, ''), enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps,
		       COALESCE(cron, ''), COALESCE(cron_timezone, ''), skip_if_running, undo_on_failure,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''),
		       created_at
		FROM pipeline_versions
		WHERE pipeline_id = $1 AND version = $2`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}

	var v domain.PipelineVersion
	err := q.db.QueryRow(ctx, query, args...).Scan(
		&v.ID, &v.PipelineID, &v.Version, &v.ProjectID, &v.Name, &v.Slug,
		&v.Description, &v.Enabled, &v.TimeoutSecs, &v.MaxConcurrentRuns,
		&v.MaxParallelSteps, &v.Cron, &v.CronTimezone, &v.SkipIfRunning, &v.UndoOnFailure,
		&v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineNotFound
		}
		return nil, fmt.Errorf("get pipeline version: %w", err)
	}
	return &v, nil
}

// GetPipelineVersionByVersionID retrieves a single pipeline version by its nanoid version_id.
func (q *Queries) GetPipelineVersionByVersionID(ctx context.Context, pipelineID, versionID string) (*domain.PipelineVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineVersionByVersionID")
	defer span.End()

	return q.getPipelineVersionByVersionID(ctx, pipelineID, versionID, "")
}

// GetPipelineVersionByVersionIDScoped is GetPipelineVersionByVersionID for a version of a pipeline
// of the project.
func (q *Queries) GetPipelineVersionByVersionIDScoped(ctx context.Context, scope ProjectScope, pipelineID, versionID string) (*domain.PipelineVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineVersionByVersionIDScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline version by version_id: %w", err)
	}
	return q.getPipelineVersionByVersionID(ctx, pipelineID, versionID, projectID)
}

// getPipelineVersionByVersionID reads one version. A projectID holds it to that project.
func (q *Queries) getPipelineVersionByVersionID(ctx context.Context, pipelineID, versionID, projectID string) (*domain.PipelineVersion, error) {
	within := ""
	args := []any{pipelineID, versionID}
	if projectID != "" {
		within = " AND project_id = $3 AND " + liveProject("$3")
		args = append(args, projectID)
	}
	query := `
		SELECT id, pipeline_id, version, project_id, name, slug,
		       COALESCE(description, ''), enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps,
		       COALESCE(cron, ''), COALESCE(cron_timezone, ''), skip_if_running, undo_on_failure,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''),
		       created_at
		FROM pipeline_versions
		WHERE pipeline_id = $1 AND version_id = $2` + within

	var v domain.PipelineVersion
	err := q.db.QueryRow(ctx, query, args...).Scan(
		&v.ID, &v.PipelineID, &v.Version, &v.ProjectID, &v.Name, &v.Slug,
		&v.Description, &v.Enabled, &v.TimeoutSecs, &v.MaxConcurrentRuns,
		&v.MaxParallelSteps, &v.Cron, &v.CronTimezone, &v.SkipIfRunning, &v.UndoOnFailure,
		&v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineVersionNotFound
		}
		return nil, fmt.Errorf("get pipeline version by version_id: %w", err)
	}
	return &v, nil
}

// ListRetrySettingsOfSteps returns, by the id of the step run, what the steps of those step runs set
// about the retries of their job runs. Only the retry fields are filled in. The reaper asks for the
// steps of runs of many projects.
func (q *Queries) ListRetrySettingsOfSteps(ctx context.Context, system SystemScope, stepRunIDs []string) (map[string]*domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRetrySettingsOfSteps")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list retry settings of steps: %w", err)
	}
	settings := make(map[string]*domain.PipelineStep, len(stepRunIDs))
	if len(stepRunIDs) == 0 {
		return settings, nil
	}
	rows, err := q.db.Query(ctx, `
		SELECT sr.id, wvs.step_ref, wvs.retry_max_attempts, wvs.retry_backoff, wvs.retry_initial_delay_secs, wvs.retry_max_delay_secs
		FROM pipeline_step_runs sr
		JOIN pipeline_runs w ON w.id = sr.pipeline_run_id
		JOIN pipeline_versions wv ON wv.pipeline_id = w.pipeline_id AND wv.version = w.pipeline_version
		JOIN pipeline_version_steps wvs ON wvs.pipeline_version_id = wv.id AND wvs.step_ref = sr.step_ref
		WHERE sr.id = ANY($1::uuid[])`, stepRunIDs)
	if err != nil {
		return nil, fmt.Errorf("list retry settings of steps: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var step domain.PipelineStep
		var maxAttempts, initial, ceiling *int
		var backoff *string
		if err := rows.Scan(&id, &step.StepRef, &maxAttempts, &backoff, &initial, &ceiling); err != nil {
			return nil, fmt.Errorf("list retry settings of steps: %w", err)
		}
		step.RetryMaxAttempts = lo.FromPtr(maxAttempts)
		step.RetryBackoff = domain.RetryBackoffPolicy(lo.FromPtr(backoff))
		step.RetryInitialDelaySecs, step.RetryMaxDelaySecs = lo.FromPtr(initial), lo.FromPtr(ceiling)
		settings[id] = &step
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list retry settings of steps: %w", err)
	}
	return settings, nil
}
