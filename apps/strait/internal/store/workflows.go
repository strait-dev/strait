package store

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
)

func (q *Queries) CreateWorkflow(ctx context.Context, w *domain.Workflow) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflow")
	defer span.End()

	if err := q.requireCurrentProjectContext(ctx, w.ProjectID); err != nil {
		return fmt.Errorf("create workflow: %w", err)
	}
	// The check above reads the project the transaction was held to, so it runs
	// before the write binds the record's own.
	q = q.forRecord(ctx, w.ProjectID)
	if w.ID == "" {
		w.ID = uuid.Must(uuid.NewV7()).String()
	}
	w.Version = 1
	if w.VersionID == "" {
		w.VersionID = domain.NewVersionID()
	}
	if w.VersionPolicy == "" {
		w.VersionPolicy = domain.VersionPolicyPin
	}

	tagsJSON, err := marshalTags(w.Tags)
	if err != nil {
		return fmt.Errorf("create workflow: %w", err)
	}

	query := `
		INSERT INTO workflows (
			id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
			max_parallel_steps, cron, cron_timezone, skip_if_running,
			tags, version_id, version_policy, backwards_compatible, created_by, updated_by, environment_id
		)
		VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8, $9, $10, $11, $12,
			$13::jsonb, $14, $15, $16, $17, $18, NULLIF($19::text, '')::uuid)
		RETURNING created_at, updated_at, version`

	err = q.db.QueryRow(
		ctx,
		query,
		w.ID,
		w.ProjectID,
		w.Name,
		w.Slug,
		dbscan.NilIfEmptyString(w.Description),
		w.Enabled,
		w.TimeoutSecs,
		w.MaxConcurrentRuns,
		w.MaxParallelSteps,
		dbscan.NilIfEmptyString(w.Cron),
		dbscan.NilIfEmptyString(w.CronTimezone),
		w.SkipIfRunning,
		tagsJSON,
		w.VersionID,
		string(w.VersionPolicy),
		w.BackwardsCompatible,
		dbscan.NilIfEmptyString(w.CreatedBy),
		dbscan.NilIfEmptyString(w.UpdatedBy),
		callerEnvironment(ctx),
	).Scan(&w.CreatedAt, &w.UpdatedAt, &w.Version)
	if err != nil {
		return fmt.Errorf("create workflow: %w", workflowSlugError(err, w.Slug))
	}

	return nil
}

// workflowSlugError names a write that claims a slug another workflow of the
// project holds.
func workflowSlugError(err error, slug string) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.ConstraintName == "workflows_project_id_slug_key" {
		return fmt.Errorf("workflow with slug %q: %w", slug, ErrWorkflowSlugConflict)
	}
	return err
}

func (q *Queries) requireCurrentProjectContext(ctx context.Context, projectID string) error {
	var currentProjectID string
	if err := q.db.QueryRow(ctx, `SELECT COALESCE(current_setting('app.current_project_id', true), '')`).Scan(&currentProjectID); err != nil {
		return fmt.Errorf("read project context: %w", err)
	}
	if currentProjectID != "" && currentProjectID != projectID {
		return ErrProjectContextMismatch
	}
	return nil
}

// workflowSelect is the columns scanWorkflow reads.
const workflowSelect = `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, skip_if_running, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM workflows`

func (q *Queries) GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflow")
	defer span.End()

	query := workflowSelect + `
		WHERE id = $1`

	w, err := scanWorkflow(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowNotFound
		}
		return nil, fmt.Errorf("get workflow: %w", err)
	}

	return w, nil
}

func (q *Queries) GetWorkflowBySlug(ctx context.Context, projectID, slug string) (*domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowBySlug")
	defer span.End()

	query := `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, skip_if_running, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM workflows
		WHERE project_id = $1 AND slug = $2`

	w, err := scanWorkflow(q.db.QueryRow(ctx, query, projectID, slug))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowNotFound
		}
		return nil, fmt.Errorf("get workflow by slug: %w", err)
	}

	return w, nil
}

// ListWorkflowsScoped lists the workflows of the project, newest first. A soft-deleted project lists
// none.
func (q *Queries) ListWorkflowsScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}

	query := `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, skip_if_running, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM workflows
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	query += inEnvironment(&args, "environment_id", environmentID)
	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	defer rows.Close()

	workflows := make([]domain.Workflow, 0, 16)
	for rows.Next() {
		workflow, scanErr := scanWorkflow(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list workflows scan: %w", scanErr)
		}
		workflows = append(workflows, *workflow)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflows rows: %w", err)
	}

	return workflows, nil
}

func (q *Queries) UpdateWorkflow(ctx context.Context, w *domain.Workflow) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateWorkflow")
	defer span.End()

	if _, ok := q.db.(TxBeginner); ok {
		return q.withTx(ctx, func(tx *Queries) error {
			return tx.updateWorkflowLocked(ctx, w)
		})
	}
	return q.updateWorkflowLocked(ctx, w)
}

func (q *Queries) updateWorkflowLocked(ctx context.Context, w *domain.Workflow) error {
	var locked bool
	if err := q.db.QueryRow(ctx, `SELECT TRUE FROM workflows WHERE id = $1 FOR UPDATE`, w.ID).Scan(&locked); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrWorkflowNotFound
		}
		return fmt.Errorf("update workflow lock: %w", err)
	}

	newVersionID := domain.NewVersionID()

	tagsJSON, err := marshalTags(w.Tags)
	if err != nil {
		return fmt.Errorf("update workflow: %w", err)
	}

	// The snapshot is named from the row's version, not the caller's copy, and
	// the row is locked before the statement starts. Two concurrent edits then
	// queue on the row and each snapshots the version it actually replaces,
	// instead of colliding on the snapshot key.
	query := `
		WITH snapshot AS (
			INSERT INTO workflow_versions (
				id, workflow_id, version, project_id, name, slug, description, enabled,
				timeout_secs, max_concurrent_runs, max_parallel_steps, cron, cron_timezone, skip_if_running,
				backwards_compatible, created_by, updated_by, environment_id
			)
			SELECT id || ':v' || version || '-pre', id, version, project_id, name, slug, description, enabled,
			       timeout_secs, max_concurrent_runs, max_parallel_steps, cron, cron_timezone, skip_if_running,
			       backwards_compatible, created_by, updated_by, environment_id
			FROM workflows WHERE id = $11
			ON CONFLICT DO NOTHING
		)
		UPDATE workflows
		SET name = $1,
		    slug = $2,
		    description = $3,
		    enabled = $4,
		    timeout_secs = $5,
		    max_concurrent_runs = $6,
		    max_parallel_steps = $7,
		    cron = $8,
		    cron_timezone = $9,
		    skip_if_running = $10,
		    tags = $12::jsonb,
		    version_id = $13,
		    updated_by = $14,
		    version_policy = $15,
		    backwards_compatible = $16,
		    version = version + 1,
		    updated_at = NOW()
		WHERE id = $11
		RETURNING updated_at, version, version_id`

	err = q.db.QueryRow(
		ctx,
		query,
		w.Name,
		w.Slug,
		dbscan.NilIfEmptyString(w.Description),
		w.Enabled,
		w.TimeoutSecs,
		w.MaxConcurrentRuns,
		w.MaxParallelSteps,
		dbscan.NilIfEmptyString(w.Cron),
		dbscan.NilIfEmptyString(w.CronTimezone),
		w.SkipIfRunning,
		w.ID,
		tagsJSON,
		newVersionID,
		dbscan.NilIfEmptyString(w.UpdatedBy),
		string(w.VersionPolicy),
		w.BackwardsCompatible,
	).Scan(&w.UpdatedAt, &w.Version, &w.VersionID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrWorkflowNotFound
		}
		return fmt.Errorf("update workflow: %w", workflowSlugError(err, w.Slug))
	}

	return nil
}

func (q *Queries) DeleteWorkflow(ctx context.Context, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteWorkflow")
	defer span.End()

	if _, ok := q.db.(TxBeginner); ok {
		return q.withTx(ctx, func(tx *Queries) error {
			return tx.deleteWorkflowTx(ctx, id)
		})
	}

	return q.deleteWorkflowTx(ctx, id)
}

// ErrWorkflowHasActiveRuns is returned when deleting a workflow that still has
// non-terminal runs.
var ErrWorkflowHasActiveRuns = errors.New("workflow has active runs")

func (q *Queries) deleteWorkflowTx(ctx context.Context, id string) error {
	var exists bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM workflows WHERE id = $1 FOR UPDATE)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("delete workflow lock: %w", err)
	}
	if !exists {
		return ErrWorkflowNotFound
	}

	var activeCount int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM workflow_runs
		WHERE workflow_id = $1
		  AND status NOT IN ('completed', 'failed', 'timed_out', 'canceled', 'compensated', 'compensation_failed')`,
		id,
	).Scan(&activeCount)
	if err != nil {
		return fmt.Errorf("delete workflow check active runs: %w", err)
	}
	if activeCount > 0 {
		return ErrWorkflowHasActiveRuns
	}

	if _, err := q.db.Exec(ctx, `
		DELETE FROM event_triggers
		WHERE workflow_run_id IN (SELECT id FROM workflow_runs WHERE workflow_id = $1)`,
		id,
	); err != nil {
		return fmt.Errorf("delete workflow event triggers: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM workflow_runs WHERE workflow_id = $1`, id); err != nil {
		return fmt.Errorf("delete workflow runs: %w", err)
	}

	tag, err := q.db.Exec(ctx, `DELETE FROM workflows WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete workflow: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrWorkflowNotFound
	}

	return nil
}

func scanWorkflow(scanner scanTarget) (*domain.Workflow, error) {
	var workflow domain.Workflow
	var description *string
	var cron *string
	var cronTimezone *string
	var tagsJSON []byte
	var versionID *string
	var versionPolicy *string
	var createdBy *string
	var updatedBy *string

	err := scanner.Scan(
		&workflow.ID,
		&workflow.ProjectID,
		&workflow.Name,
		&workflow.Slug,
		&description,
		&workflow.Enabled,
		&workflow.Version,
		&workflow.TimeoutSecs,
		&workflow.MaxConcurrentRuns,
		&workflow.MaxParallelSteps,
		&cron,
		&cronTimezone,
		&workflow.SkipIfRunning,
		&tagsJSON,
		&versionID,
		&versionPolicy,
		&workflow.BackwardsCompatible,
		&createdBy,
		&updatedBy,
		&workflow.CreatedAt,
		&workflow.UpdatedAt,
		&workflow.EnvironmentID,
	)
	if err != nil {
		return nil, err
	}

	if description != nil {
		workflow.Description = *description
	}
	if cron != nil {
		workflow.Cron = *cron
	}
	if cronTimezone != nil {
		workflow.CronTimezone = *cronTimezone
	}
	if len(tagsJSON) > 0 {
		tags, tagErr := unmarshalTags(tagsJSON)
		if tagErr != nil {
			return nil, tagErr
		}
		workflow.Tags = tags
	}
	if versionID != nil {
		workflow.VersionID = *versionID
	}
	if versionPolicy != nil {
		workflow.VersionPolicy = domain.VersionPolicy(*versionPolicy)
	}
	if createdBy != nil {
		workflow.CreatedBy = *createdBy
	}
	if updatedBy != nil {
		workflow.UpdatedBy = *updatedBy
	}

	return &workflow, nil
}

// ListCronWorkflows returns the workflow schedules that may fire. The timezone
// of a workflow with none of its own is the project's.
// cronWorkflowColumns are the columns of a workflow as the schedule leader reads
// it: a workflow without a time zone of its own takes the project's.
const cronWorkflowColumns = `w.id, w.project_id, w.name, w.slug, w.description, w.enabled, w.version, w.timeout_secs, w.max_concurrent_runs,
		       w.max_parallel_steps, w.cron,
		       COALESCE(NULLIF(w.cron_timezone, ''), (SELECT s.timezone FROM project_settings s WHERE s.project_id = w.project_id)),
		       w.skip_if_running, w.tags, w.version_id, w.version_policy, w.backwards_compatible, w.created_by, w.updated_by, w.created_at, w.updated_at, COALESCE(w.environment_id::text, '')`

func (q *Queries) ListCronWorkflows(ctx context.Context) ([]domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCronWorkflows")
	defer span.End()

	workflows, err := q.queryCronWorkflows(ctx, "list cron workflows", `
		SELECT `+cronWorkflowColumns+`
		FROM workflows w
		JOIN projects p ON p.id = w.project_id
		WHERE w.enabled = TRUE
		  AND w.cron IS NOT NULL
		  AND w.cron <> ''
		  AND p.deleted_at IS NULL
		  AND p.suspended_at IS NULL
		ORDER BY w.created_at DESC`)
	if err != nil {
		return nil, err
	}
	return workflows, nil
}

// queryCronWorkflows runs a query of the schedule columns. op names the caller in errors.
func (q *Queries) queryCronWorkflows(ctx context.Context, op, query string, args ...any) ([]domain.Workflow, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()

	workflows := make([]domain.Workflow, 0, 8)
	for rows.Next() {
		workflow, scanErr := scanWorkflow(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("%s scan: %w", op, scanErr)
		}
		workflows = append(workflows, *workflow)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s rows: %w", op, err)
	}
	return workflows, nil
}

// ListWorkflowsByTagScoped lists the workflows of the project that carry the tag, newest first. An
// empty tagValue matches any value of the key.
func (q *Queries) ListWorkflowsByTagScoped(ctx context.Context, scope TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowsByTagScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflows by tag: %w", err)
	}

	base := `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, skip_if_running, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM workflows
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID, tagKey}
	if tagValue == "" {
		base += ` AND tags ? $2`
	} else {
		base += ` AND tags ->> $2 = ` + args.add(tagValue)
	}

	base += inEnvironment(&args, "environment_id", environmentID)
	base += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	base += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, base, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflows by tag: %w", err)
	}
	defer rows.Close()

	workflows := make([]domain.Workflow, 0, limit)
	for rows.Next() {
		wf, scanErr := scanWorkflow(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list workflows by tag scan: %w", scanErr)
		}
		workflows = append(workflows, *wf)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflows by tag rows: %w", err)
	}

	return workflows, nil
}
