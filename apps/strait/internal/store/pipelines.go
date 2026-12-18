package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// CreatePipeline writes a pipeline and its first version, with the given steps, in one statement. It
// fills in the ids and defaults of steps.
//
//nolint:maintidx // One insert with a parameter per column.
func (q *Queries) CreatePipeline(ctx context.Context, w *domain.Pipeline, steps ...domain.PipelineStep) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipeline")
	defer span.End()

	if err := q.requireCurrentProjectContext(ctx, w.ProjectID); err != nil {
		return fmt.Errorf("create pipeline: %w", err)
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
	if w.CronOverlapPolicy == "" {
		w.CronOverlapPolicy = domain.OverlapPolicyAllow
	}

	tagsJSON, err := marshalTags(w.Tags)
	if err != nil {
		return fmt.Errorf("create pipeline: %w", err)
	}
	if err := preparePipelineSteps(w.ID, steps); err != nil {
		return fmt.Errorf("create pipeline: %w", err)
	}
	definition, err := pipelineDocument(w, steps)
	if err != nil {
		return fmt.Errorf("create pipeline: %w", err)
	}

	query := `
		WITH ` + pipelineStepJobs("$21") + `,
		created AS (
			INSERT INTO pipelines (
				id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
				max_parallel_steps, cron, cron_timezone, cron_overlap_policy,
				tags, version_id, version_policy, backwards_compatible, created_by, updated_by, environment_id, undo_on_failure
			)
			SELECT $1, $2, $3, $4, $5, $6, 1, $7, $8, $9, $10, $11, $12,
				$13::jsonb, $14, $15, $16, $17, $18, NULLIF($19::text, '')::uuid, $20
			WHERE ` + pipelineStepJobsExist("$21") + `
			RETURNING *
		),
		version AS (` + insertPipelineVersion("created w", "$22::jsonb") + `)
		SELECT created_at, updated_at, version FROM created`

	err = q.changeConfig(ctx, w.ProjectID, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(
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
			string(w.CronOverlapPolicy),
			tagsJSON,
			w.VersionID,
			string(w.VersionPolicy),
			w.BackwardsCompatible,
			dbscan.NilIfEmptyString(w.CreatedBy),
			dbscan.NilIfEmptyString(w.UpdatedBy),
			callerEnvironment(ctx),
			w.UndoOnFailure,
			jobsOfPipelineSteps(steps),
			definition,
		).Scan(&w.CreatedAt, &w.UpdatedAt, &w.Version)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("create pipeline: %w", ErrPipelineStepJobNotFound)
	}
	if err != nil {
		return fmt.Errorf("create pipeline: %w", pipelineSlugError(err, w.Slug))
	}

	return nil
}

// pipelineSlugError names a write that claims a slug another pipeline of the
// project holds.
func pipelineSlugError(err error, slug string) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.ConstraintName == "pipelines_project_id_slug_key" {
		return fmt.Errorf("pipeline with slug %q: %w", slug, ErrPipelineSlugConflict)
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

// pipelineSelect is the columns scanPipeline reads.
const pipelineSelect = `
		SELECT ` + pipelineColumns + `
		FROM pipelines`

const pipelineColumns = `id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, cron_overlap_policy, undo_on_failure, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')`

func (q *Queries) GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipeline")
	defer span.End()

	query := pipelineSelect + `
		WHERE id = $1`

	w, err := scanPipeline(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineNotFound
		}
		return nil, fmt.Errorf("get pipeline: %w", err)
	}

	return w, nil
}

func (q *Queries) GetPipelineBySlug(ctx context.Context, projectID, slug string) (*domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineBySlug")
	defer span.End()

	query := `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, cron_overlap_policy, undo_on_failure, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM pipelines
		WHERE project_id = $1 AND slug = $2`

	w, err := scanPipeline(q.db.QueryRow(ctx, query, projectID, slug))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineNotFound
		}
		return nil, fmt.Errorf("get pipeline by slug: %w", err)
	}

	return w, nil
}

// ListPipelinesScoped lists the pipelines of the project, newest first. A soft-deleted project lists
// none.
func (q *Queries) ListPipelinesScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelinesScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}

	query := `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, cron_overlap_policy, undo_on_failure, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM pipelines
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	query += inEnvironment(&args, "environment_id", environmentID)
	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	defer rows.Close()

	pipelines := make([]domain.Pipeline, 0, 16)
	for rows.Next() {
		pipeline, scanErr := scanPipeline(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipelines scan: %w", scanErr)
		}
		pipelines = append(pipelines, *pipeline)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipelines rows: %w", err)
	}

	return pipelines, nil
}

// UpdatePipeline writes the settings of w as the next version of the pipeline, with the steps of the
// version before it. It returns ErrRowChanged when the pipeline was changed after w was read.
func (q *Queries) UpdatePipeline(ctx context.Context, w *domain.Pipeline) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdatePipeline")
	defer span.End()

	return q.publishPipeline(ctx, w, nil)
}

// PublishPipeline writes the settings of w and the given steps as the next version of the pipeline. It
// fills in the ids and defaults of steps.
func (q *Queries) PublishPipeline(ctx context.Context, w *domain.Pipeline, steps []domain.PipelineStep) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PublishPipeline")
	defer span.End()

	if steps == nil {
		steps = []domain.PipelineStep{}
	}
	return q.publishPipeline(ctx, w, steps)
}

// publishPipeline keeps the steps of the current version when steps is nil.
func (q *Queries) publishPipeline(ctx context.Context, w *domain.Pipeline, steps []domain.PipelineStep) error {
	q = q.forRecord(ctx, w.ProjectID)
	if err := preparePipelineSteps(w.ID, steps); err != nil {
		return fmt.Errorf("update pipeline: %w", err)
	}
	return q.changeConfig(ctx, w.ProjectID, func(ctx context.Context, q *Queries) error {
		return q.withTxInheritKeys(ctx, func(tx *Queries) error {
			return tx.publishPipelineLocked(ctx, w, steps)
		})
	})
}

//nolint:maintidx // One statement with a parameter per column.
func (q *Queries) publishPipelineLocked(ctx context.Context, w *domain.Pipeline, steps []domain.PipelineStep) error {
	if err := q.lockPipelineGraphFor(ctx, w.ProjectID, steps); err != nil {
		return fmt.Errorf("update pipeline: %w", err)
	}
	// Two edits queue on the row. An edit raises the version and any other change updated_at, so the second
	// finds that its copy is old.
	var current bool
	if err := q.db.QueryRow(ctx, `SELECT version = $2 AND updated_at = $3 FROM pipelines WHERE id = $1 FOR UPDATE`,
		w.ID, w.Version, w.UpdatedAt).Scan(&current); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrPipelineNotFound
		}
		return fmt.Errorf("update pipeline lock: %w", err)
	}
	if !current {
		return ErrRowChanged
	}
	if err := q.checkPipelineLoop(ctx, w.ProjectID, w.ID, subPipelinesOf(steps)); err != nil {
		return fmt.Errorf("update pipeline: %w", err)
	}

	newVersionID := domain.NewVersionID()
	if w.CronOverlapPolicy == "" {
		w.CronOverlapPolicy = domain.OverlapPolicyAllow
	}

	tagsJSON, err := marshalTags(w.Tags)
	if err != nil {
		return fmt.Errorf("update pipeline: %w", err)
	}
	definition, err := pipelineDocument(w, steps)
	if err != nil {
		return fmt.Errorf("update pipeline: %w", err)
	}

	query := `
		WITH ` + pipelineStepJobs("$18") + `,
		kept AS (
			SELECT v.definition -> 'steps' AS steps
			FROM pipelines w JOIN pipeline_versions v ON v.pipeline_id = w.id AND v.version = w.version
			WHERE w.id = $11
		),
		updated AS (
			UPDATE pipelines
			SET name = $1,
			    slug = $2,
			    description = $3,
			    enabled = $4,
			    timeout_secs = $5,
			    max_concurrent_runs = $6,
			    max_parallel_steps = $7,
			    cron = $8,
			    cron_timezone = $9,
			    cron_overlap_policy = $10,
			    tags = $12::jsonb,
			    version_id = $13,
			    updated_by = $14,
			    version_policy = $15,
			    backwards_compatible = $16,
			    undo_on_failure = $17,
			    version = version + 1,
			    updated_at = NOW()
			WHERE id = $11 AND ` + pipelineStepJobsExist("$18") + `
			RETURNING *
		),
		version AS (` + insertPipelineVersion("updated w", `
				CASE WHEN $20 THEN $19::jsonb || jsonb_build_object('steps', COALESCE((SELECT steps FROM kept), '[]'::jsonb))
				     ELSE $19::jsonb END`) + `)
		SELECT updated_at, version, version_id FROM updated`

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
		string(w.CronOverlapPolicy),
		w.ID,
		tagsJSON,
		newVersionID,
		dbscan.NilIfEmptyString(w.UpdatedBy),
		string(w.VersionPolicy),
		w.BackwardsCompatible,
		w.UndoOnFailure,
		jobsOfPipelineSteps(steps),
		definition,
		steps == nil,
	).Scan(&w.UpdatedAt, &w.Version, &w.VersionID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrPipelineStepJobNotFound
		}
		return fmt.Errorf("update pipeline: %w", pipelineSlugError(err, w.Slug))
	}

	return nil
}

func (q *Queries) DeletePipeline(ctx context.Context, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeletePipeline")
	defer span.End()

	if _, ok := q.db.(TxBeginner); ok {
		return q.withTx(ctx, func(tx *Queries) error {
			return tx.deletePipelineTx(ctx, id)
		})
	}

	return q.deletePipelineTx(ctx, id)
}

// ErrPipelineHasActiveRuns is returned when deleting a pipeline that still has
// runs that are not over, or whose undo is not.
var ErrPipelineHasActiveRuns = errors.New("pipeline has active runs")

// releaseStepsOfPipelineSQL lets go of the outputs that the steps and the undo steps of every run of the
// pipeline $1 keep in object storage.
var releaseStepsOfPipelineSQL = `
	WITH doomed AS (SELECT id, project_id FROM runs WHERE kind = 'pipeline' AND definition_id = $1),
	step_owners AS (
		SELECT r.project_id, s.id FROM doomed r JOIN pipeline_step_runs s ON s.pipeline_run_id = r.id
		UNION ALL
		SELECT r.project_id, c.id FROM doomed r JOIN compensation_runs c ON c.pipeline_run_id = r.id
	),
	` + strings.TrimSuffix(releaseBigValues("step_owners", ValueOwnerStep), ",\n") + `
	SELECT count(*) FROM gone_value_refs`

func (q *Queries) deletePipelineTx(ctx context.Context, id string) error {
	if err := q.sharePipelineConfig(ctx, id); err != nil {
		return fmt.Errorf("delete pipeline: %w", err)
	}
	var exists bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pipelines WHERE id = $1 FOR UPDATE)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("delete pipeline lock: %w", err)
	}
	if !exists {
		return ErrPipelineNotFound
	}

	var activeCount int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM runs
		WHERE kind = 'pipeline' AND definition_id = $1
		  AND (index_state IN ('pipeline_running', 'pipeline_paused') OR undo_state = 'running')`,
		id,
	).Scan(&activeCount)
	if err != nil {
		return fmt.Errorf("delete pipeline check active runs: %w", err)
	}
	if activeCount > 0 {
		return ErrPipelineHasActiveRuns
	}

	if _, err := q.db.Exec(ctx, `
		DELETE FROM run_waits
		WHERE pipeline_run_id IN (SELECT id FROM runs WHERE kind = 'pipeline' AND definition_id = $1)`,
		id,
	); err != nil {
		return fmt.Errorf("delete pipeline event triggers: %w", err)
	}
	// The steps go with their runs by a cascade, which would leave the outputs they keep in object storage.
	if _, err := q.db.Exec(ctx, releaseStepsOfPipelineSQL, id); err != nil {
		return fmt.Errorf("delete pipeline step outputs: %w", err)
	}
	if _, err := q.db.Exec(ctx, deletePipelineRunsSQL(`SELECT id FROM runs WHERE kind = 'pipeline' AND definition_id = $1`), id); err != nil {
		return fmt.Errorf("delete pipeline runs: %w", err)
	}

	tag, err := q.db.Exec(ctx, `DELETE FROM pipelines WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete pipeline: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrPipelineNotFound
	}

	return nil
}

func scanPipeline(scanner scanTarget) (*domain.Pipeline, error) {
	return scanPipelineWith(scanner)
}

// scanPipelineWith scans the columns of a pipeline and then the columns after them, which are extra.
func scanPipelineWith(scanner scanTarget, extra ...any) (*domain.Pipeline, error) {
	var pipeline domain.Pipeline
	var description *string
	var cron *string
	var cronTimezone *string
	var tagsJSON []byte
	var versionID *string
	var versionPolicy *string
	var createdBy *string
	var updatedBy *string

	err := scanner.Scan(append([]any{
		&pipeline.ID,
		&pipeline.ProjectID,
		&pipeline.Name,
		&pipeline.Slug,
		&description,
		&pipeline.Enabled,
		&pipeline.Version,
		&pipeline.TimeoutSecs,
		&pipeline.MaxConcurrentRuns,
		&pipeline.MaxParallelSteps,
		&cron,
		&cronTimezone,
		&pipeline.CronOverlapPolicy,
		&pipeline.UndoOnFailure,
		&tagsJSON,
		&versionID,
		&versionPolicy,
		&pipeline.BackwardsCompatible,
		&createdBy,
		&updatedBy,
		&pipeline.CreatedAt,
		&pipeline.UpdatedAt,
		&pipeline.EnvironmentID,
	}, extra...)...)
	if err != nil {
		return nil, err
	}

	pipeline.Description = lo.FromPtr(description)
	pipeline.Cron = lo.FromPtr(cron)
	pipeline.CronTimezone = lo.FromPtr(cronTimezone)
	if len(tagsJSON) > 0 {
		tags, tagErr := unmarshalTags(tagsJSON)
		if tagErr != nil {
			return nil, tagErr
		}
		pipeline.Tags = tags
	}
	pipeline.VersionID = lo.FromPtr(versionID)
	pipeline.VersionPolicy = domain.VersionPolicy(lo.FromPtr(versionPolicy))
	pipeline.CreatedBy = lo.FromPtr(createdBy)
	pipeline.UpdatedBy = lo.FromPtr(updatedBy)

	return &pipeline, nil
}

// ListCronPipelines returns the pipeline schedules that may fire. The timezone
// of a pipeline with none of its own is the project's.
// cronPipelineColumns are the columns of a pipeline as the schedule leader reads
// it: a pipeline without a time zone of its own takes the project's.
const cronPipelineColumns = `w.id, w.project_id, w.name, w.slug, w.description, w.enabled, w.version, w.timeout_secs, w.max_concurrent_runs,
		       w.max_parallel_steps, w.cron,
		       COALESCE(NULLIF(w.cron_timezone, ''), (SELECT s.timezone FROM project_settings s WHERE s.project_id = w.project_id)),
		       w.cron_overlap_policy, w.undo_on_failure, w.tags, w.version_id, w.version_policy, w.backwards_compatible, w.created_by, w.updated_by, w.created_at, w.updated_at, COALESCE(w.environment_id::text, '')`

func (q *Queries) ListCronPipelines(ctx context.Context) ([]domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCronPipelines")
	defer span.End()

	pipelines, err := q.queryCronPipelines(ctx, "list cron pipelines", `
		SELECT `+cronPipelineColumns+`
		FROM pipelines w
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
	return pipelines, nil
}

// queryCronPipelines runs a query of the schedule columns. op names the caller in errors.
func (q *Queries) queryCronPipelines(ctx context.Context, op, query string, args ...any) ([]domain.Pipeline, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()

	pipelines := make([]domain.Pipeline, 0, 8)
	for rows.Next() {
		pipeline, scanErr := scanPipeline(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("%s scan: %w", op, scanErr)
		}
		pipelines = append(pipelines, *pipeline)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s rows: %w", op, err)
	}
	return pipelines, nil
}

// ListPipelinesByTagScoped lists the pipelines of the project that carry the tag, newest first. An
// empty tagValue matches any value of the key.
func (q *Queries) ListPipelinesByTagScoped(ctx context.Context, scope TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelinesByTagScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipelines by tag: %w", err)
	}

	query := `
		SELECT id, project_id, name, slug, description, enabled, version, timeout_secs, max_concurrent_runs,
		       max_parallel_steps, cron, cron_timezone, cron_overlap_policy, undo_on_failure, tags, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM pipelines
		WHERE project_id = $1 AND ` + liveProject("$1")
	return listTagged(ctx, q.db, taggedQuery[domain.Pipeline]{
		op: "list pipelines by tag", query: query, scan: scanPipeline, environmentID: environmentID,
	}, sqlArgs{projectID, tagKey}, tagValue, limit, cursor)
}
