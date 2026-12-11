package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

func workflowVersionSnapshotID(workflowID string, version int) string {
	return fmt.Sprintf("%s:v%d", workflowID, version)
}

//nolint:maintidx // The version row and its steps are written together.
func (q *Queries) CreateWorkflowVersionSnapshot(ctx context.Context, workflowID string, version int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowVersionSnapshot")
	defer span.End()

	versionID := workflowVersionSnapshotID(workflowID, version)

	insertVersion := `
		INSERT INTO workflow_versions (
			id, workflow_id, version, project_id, name, slug, description, enabled,
			timeout_secs, max_concurrent_runs, max_parallel_steps, cron, cron_timezone, skip_if_running,
			version_id, created_by, updated_by, environment_id
		)
		SELECT $1, id, version, project_id, name, slug, description, enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps, cron, cron_timezone, skip_if_running,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''), environment_id
		FROM workflows
		WHERE id = $2 AND version = $3
		ON CONFLICT (workflow_id, version)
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
			version_id = EXCLUDED.version_id,
			created_by = EXCLUDED.created_by,
			updated_by = EXCLUDED.updated_by`

	tag, err := q.db.Exec(ctx, insertVersion, versionID, workflowID, version)
	if err != nil {
		return fmt.Errorf("insert workflow version snapshot: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrWorkflowNotFound
	}

	if _, err := q.db.Exec(ctx, `DELETE FROM workflow_version_steps WHERE workflow_version_id = $1`, versionID); err != nil {
		return fmt.Errorf("clear workflow version steps: %w", err)
	}

	insertSteps := `
		INSERT INTO workflow_version_steps (
			id, workflow_version_id, job_id, step_ref, depends_on, condition, on_failure, payload,
			step_type, approval_timeout_secs, approval_approvers,
			retry_max_attempts, retry_backoff, retry_initial_delay_secs, retry_max_delay_secs,
			timeout_secs_override, output_transform,
			sub_workflow_id, max_nesting_depth,
			event_key, event_timeout_secs, event_notify_url, sleep_duration_secs, event_emit_key,
			concurrency_key, resource_class,
			cost_gate_threshold_microusd, cost_gate_timeout_secs, cost_gate_default_action,
			expected_duration_secs, stage_notifications,
			compensation_job_id, compensation_timeout_secs,
			workflow_step_id, event_filter_expr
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
			sub_workflow_id,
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
		FROM workflow_steps
		WHERE workflow_id = $2`

	if _, err := q.db.Exec(ctx, insertSteps, versionID, workflowID); err != nil {
		return fmt.Errorf("insert workflow version steps snapshot: %w", err)
	}

	return nil
}

// ListStepsByWorkflowVersion returns the steps one version holds, under the ids
// that version's step runs name. It reads the snapshot alone: editing the
// workflow replaces the live step rows, which a pinned run never sees.
func (q *Queries) ListStepsByWorkflowVersion(ctx context.Context, workflowID string, version int) ([]domain.WorkflowStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByWorkflowVersion")
	defer span.End()

	return q.listStepsByWorkflowVersion(ctx, workflowID, version, "")
}

// ListStepsByWorkflowVersionScoped is ListStepsByWorkflowVersion for a version of a workflow of
// the project.
func (q *Queries) ListStepsByWorkflowVersionScoped(ctx context.Context, scope ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByWorkflowVersionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list steps by workflow version: %w", err)
	}
	return q.listStepsByWorkflowVersion(ctx, workflowID, version, projectID)
}

// listStepsByWorkflowVersion lists the steps of one version. A projectID holds the version to that
// project.
func (q *Queries) listStepsByWorkflowVersion(ctx context.Context, workflowID string, version int, projectID string) ([]domain.WorkflowStep, error) {
	within := ""
	args := []any{workflowID, version}
	if projectID != "" {
		within = " AND wv.project_id = $3 AND " + liveProject("$3")
		args = append(args, projectID)
	}
	query := `
		SELECT
			wvs.workflow_step_id,
			wv.workflow_id,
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
			wvs.sub_workflow_id,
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
		FROM workflow_version_steps wvs
		JOIN workflow_versions wv ON wv.id = wvs.workflow_version_id
		WHERE wv.workflow_id = $1 AND wv.version = $2` + within + `
		ORDER BY wvs.created_at ASC`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list steps by workflow version: %w", err)
	}
	defer rows.Close()

	steps := make([]domain.WorkflowStep, 0, 16)
	for rows.Next() {
		step, scanErr := scanWorkflowStep(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list steps by workflow version scan: %w", scanErr)
		}
		steps = append(steps, *step)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list steps by workflow version rows: %w", err)
	}

	return steps, nil
}

func (q *Queries) CountRunningWorkflowRuns(ctx context.Context, workflowID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunningWorkflowRuns")
	defer span.End()

	return q.countRunningWorkflowRuns(ctx, workflowID, "")
}

// CountRunningWorkflowRunsScoped is CountRunningWorkflowRuns for a workflow of the project.
func (q *Queries) CountRunningWorkflowRunsScoped(ctx context.Context, scope ProjectScope, workflowID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunningWorkflowRunsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("count running workflow runs: %w", err)
	}
	return q.countRunningWorkflowRuns(ctx, workflowID, projectID)
}

// countRunningWorkflowRuns counts the running runs of a workflow. A projectID holds them to that
// project.
func (q *Queries) countRunningWorkflowRuns(ctx context.Context, workflowID, projectID string) (int, error) {
	args := sqlArgs{workflowID}
	query := `SELECT COUNT(*) FROM workflow_runs WHERE workflow_id = $1 AND status = 'running'`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}
	var count int
	err := q.db.QueryRow(ctx, query, args...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count running workflow runs: %w", err)
	}

	return count, nil
}

// ListWorkflowVersions returns version snapshots for a workflow, newest first.
func (q *Queries) ListWorkflowVersions(ctx context.Context, workflowID string, limit int) ([]domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowVersions")
	defer span.End()

	return q.listWorkflowVersions(ctx, workflowID, limit, "")
}

// ListWorkflowVersionsScoped is ListWorkflowVersions for a workflow of the project.
func (q *Queries) ListWorkflowVersionsScoped(ctx context.Context, scope ProjectScope, workflowID string, limit int) ([]domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	return q.listWorkflowVersions(ctx, workflowID, limit, projectID)
}

// listWorkflowVersions lists the versions of a workflow. A projectID holds them to that project.
func (q *Queries) listWorkflowVersions(ctx context.Context, workflowID string, limit int, projectID string) ([]domain.WorkflowVersion, error) {
	within := ""
	args := []any{workflowID, limit}
	if projectID != "" {
		within = " AND project_id = $3 AND " + liveProject("$3")
		args = append(args, projectID)
	}
	query := `
		SELECT id, workflow_id, version, project_id, name, slug,
		       COALESCE(description, ''), enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps,
		       COALESCE(cron, ''), COALESCE(cron_timezone, ''), skip_if_running,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''),
		       created_at
		FROM workflow_versions
		WHERE workflow_id = $1` + within + `
		ORDER BY version DESC
		LIMIT $2`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	defer rows.Close()

	versions := make([]domain.WorkflowVersion, 0, limit)
	for rows.Next() {
		var v domain.WorkflowVersion
		if err := rows.Scan(
			&v.ID, &v.WorkflowID, &v.Version, &v.ProjectID, &v.Name, &v.Slug,
			&v.Description, &v.Enabled, &v.TimeoutSecs, &v.MaxConcurrentRuns,
			&v.MaxParallelSteps, &v.Cron, &v.CronTimezone, &v.SkipIfRunning,
			&v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan workflow version: %w", err)
		}
		versions = append(versions, v)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow versions rows: %w", err)
	}
	return versions, nil
}

// GetWorkflowVersion retrieves a workflow version snapshot by version number.
func (q *Queries) GetWorkflowVersion(ctx context.Context, workflowID string, version int) (*domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowVersion")
	defer span.End()

	return q.getWorkflowVersion(ctx, workflowID, version, "")
}

// GetWorkflowVersionScoped is GetWorkflowVersion for a version of a workflow of the project.
func (q *Queries) GetWorkflowVersionScoped(ctx context.Context, scope ProjectScope, workflowID string, version int) (*domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowVersionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow version: %w", err)
	}
	return q.getWorkflowVersion(ctx, workflowID, version, projectID)
}

// getWorkflowVersion reads one version. A projectID holds it to that project.
func (q *Queries) getWorkflowVersion(ctx context.Context, workflowID string, version int, projectID string) (*domain.WorkflowVersion, error) {
	args := sqlArgs{workflowID, version}
	query := `
		SELECT id, workflow_id, version, project_id, name, slug,
		       COALESCE(description, ''), enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps,
		       COALESCE(cron, ''), COALESCE(cron_timezone, ''), skip_if_running,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''),
		       created_at
		FROM workflow_versions
		WHERE workflow_id = $1 AND version = $2`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}

	var v domain.WorkflowVersion
	err := q.db.QueryRow(ctx, query, args...).Scan(
		&v.ID, &v.WorkflowID, &v.Version, &v.ProjectID, &v.Name, &v.Slug,
		&v.Description, &v.Enabled, &v.TimeoutSecs, &v.MaxConcurrentRuns,
		&v.MaxParallelSteps, &v.Cron, &v.CronTimezone, &v.SkipIfRunning,
		&v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowNotFound
		}
		return nil, fmt.Errorf("get workflow version: %w", err)
	}
	return &v, nil
}

// GetWorkflowVersionByVersionID retrieves a single workflow version by its nanoid version_id.
func (q *Queries) GetWorkflowVersionByVersionID(ctx context.Context, workflowID, versionID string) (*domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowVersionByVersionID")
	defer span.End()

	return q.getWorkflowVersionByVersionID(ctx, workflowID, versionID, "")
}

// GetWorkflowVersionByVersionIDScoped is GetWorkflowVersionByVersionID for a version of a workflow
// of the project.
func (q *Queries) GetWorkflowVersionByVersionIDScoped(ctx context.Context, scope ProjectScope, workflowID, versionID string) (*domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowVersionByVersionIDScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow version by version_id: %w", err)
	}
	return q.getWorkflowVersionByVersionID(ctx, workflowID, versionID, projectID)
}

// getWorkflowVersionByVersionID reads one version. A projectID holds it to that project.
func (q *Queries) getWorkflowVersionByVersionID(ctx context.Context, workflowID, versionID, projectID string) (*domain.WorkflowVersion, error) {
	within := ""
	args := []any{workflowID, versionID}
	if projectID != "" {
		within = " AND project_id = $3 AND " + liveProject("$3")
		args = append(args, projectID)
	}
	query := `
		SELECT id, workflow_id, version, project_id, name, slug,
		       COALESCE(description, ''), enabled,
		       timeout_secs, max_concurrent_runs, max_parallel_steps,
		       COALESCE(cron, ''), COALESCE(cron_timezone, ''), skip_if_running,
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''),
		       created_at
		FROM workflow_versions
		WHERE workflow_id = $1 AND version_id = $2` + within

	var v domain.WorkflowVersion
	err := q.db.QueryRow(ctx, query, args...).Scan(
		&v.ID, &v.WorkflowID, &v.Version, &v.ProjectID, &v.Name, &v.Slug,
		&v.Description, &v.Enabled, &v.TimeoutSecs, &v.MaxConcurrentRuns,
		&v.MaxParallelSteps, &v.Cron, &v.CronTimezone, &v.SkipIfRunning,
		&v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowVersionNotFound
		}
		return nil, fmt.Errorf("get workflow version by version_id: %w", err)
	}
	return &v, nil
}
