package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// insertPipelineVersion writes the version the pipeline row in from now has. definition is the SQL of its
// document.
func insertPipelineVersion(from, definition string) string {
	return `
			INSERT INTO pipeline_versions (
				id, pipeline_id, version, project_id, environment_id, version_id,
				backwards_compatible, created_by, updated_by, definition
			)
			SELECT w.id::text || ':v' || w.version, w.id, w.version, w.project_id, w.environment_id, w.version_id,
			       w.backwards_compatible, COALESCE(w.created_by, ''), COALESCE(w.updated_by, ''),` + definition + `
			FROM ` + from
}

// pipelineStepJobs is a CTE that locks the jobs at param, which the steps of a new version run. The
// document has no foreign keys, so this is what keeps a job from going while a version that names it is
// written; DeleteJob looks for such versions after it locked the job.
func pipelineStepJobs(param string) string {
	return `step_jobs AS MATERIALIZED (SELECT id FROM jobs WHERE id = ANY(` + param + `::uuid[]) ORDER BY id FOR KEY SHARE)`
}

// pipelineStepJobsExist holds when every job of pipelineStepJobs is there.
func pipelineStepJobsExist(param string) string {
	return `(SELECT count(*) FROM step_jobs) = cardinality(` + param + `::uuid[])`
}

func jobsOfPipelineSteps(steps []domain.PipelineStep) []string {
	ids := make([]string, 0, len(steps))
	for i := range steps {
		ids = append(ids, steps[i].JobID, steps[i].CompensationJobID)
	}
	return lo.Uniq(lo.Compact(ids))
}

// pipelineDocument is the JSON a version stores. It has no steps when steps is nil.
func pipelineDocument(w *domain.Pipeline, steps []domain.PipelineStep) ([]byte, error) {
	definition := w.Definition()
	definition.Steps = steps
	if steps == nil {
		definition.Steps = []domain.PipelineStep{} // the statements that open the document read a list
	}
	doc, err := json.Marshal(definition)
	if err != nil {
		return nil, fmt.Errorf("marshal pipeline definition: %w", err)
	}
	return doc, nil
}

// preparePipelineSteps fills in what a step of a new version must have.
func preparePipelineSteps(pipelineID string, steps []domain.PipelineStep) error {
	now := time.Now().UTC()
	refs := make(map[string]struct{}, len(steps))
	for i := range steps {
		step := &steps[i]
		if _, taken := refs[step.StepRef]; taken {
			return fmt.Errorf("%w: %q", ErrPipelineStepRefTaken, step.StepRef)
		}
		refs[step.StepRef] = struct{}{}
		step.PipelineID = pipelineID
		fillPipelineStep(step, now)
	}
	return nil
}

func fillPipelineStep(step *domain.PipelineStep, now time.Time) {
	if step.ID == "" {
		step.ID = uuid.Must(uuid.NewV7()).String()
	}
	// The document holds these as text, and statements look them up by their one spelling.
	for _, id := range []*string{&step.JobID, &step.CompensationJobID, &step.SubPipelineID} {
		if parsed, err := uuid.Parse(*id); err == nil {
			*id = parsed.String()
		}
	}
	step.OnFailure = cmp.Or(step.OnFailure, domain.FailPipeline)
	step.StepType = step.StepType.OrJob()
	step.RetryBackoff = cmp.Or(step.RetryBackoff, domain.RetryBackoffExponential)
	step.ResourceClass = cmp.Or(step.ResourceClass, "small")
	if step.DependsOn == nil {
		step.DependsOn = []string{}
	}
	if step.CreatedAt.IsZero() {
		step.CreatedAt = now
	}
}

// ListStepsByPipeline lists the steps of the current version of a pipeline.
func (q *Queries) ListStepsByPipeline(ctx context.Context, pipelineID string) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipeline")
	defer span.End()

	return q.listSteps(ctx, pipelineID, currentPipelineVersion, "")
}

// ListStepsByPipelineScoped is ListStepsByPipeline for a pipeline of the project. The steps of a
// pipeline of another project are not listed.
func (q *Queries) ListStepsByPipelineScoped(ctx context.Context, scope ProjectScope, pipelineID string) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipelineScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	return q.listSteps(ctx, pipelineID, currentPipelineVersion, projectID)
}

// ListStepsByPipelineVersion returns the steps one version holds, under the ids
// that version's step runs name.
func (q *Queries) ListStepsByPipelineVersion(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipelineVersion")
	defer span.End()

	return q.listSteps(ctx, pipelineID, version, "")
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
	return q.listSteps(ctx, pipelineID, version, projectID)
}

// currentPipelineVersion stands for the version the pipeline row names.
const currentPipelineVersion = 0

// listSteps lists the steps of one version, in the order they were defined. A projectID holds the
// pipeline to that project. A version that is not there has no steps.
func (q *Queries) listSteps(ctx context.Context, pipelineID string, version int, projectID string) ([]domain.PipelineStep, error) {
	args := sqlArgs{pipelineID}
	query := `SELECT v.definition -> 'steps' FROM pipeline_versions v WHERE v.pipeline_id = $1 AND v.version = `
	if version == currentPipelineVersion {
		query += `(SELECT w.version FROM pipelines w WHERE w.id = $1)`
	} else {
		query += args.add(version)
	}
	if projectID != "" {
		project := args.add(projectID)
		query += " AND v.project_id = " + project + " AND " + liveProject(project)
	}

	var steps []domain.PipelineStep
	err := q.db.QueryRow(ctx, query, args...).Scan(&steps)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	if steps == nil {
		steps = []domain.PipelineStep{}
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

// pipelineVersionColumns is what scanPipelineVersion reads. The steps stay behind: ListStepsByPipelineVersion
// reads them.
const pipelineVersionColumns = `id, pipeline_id, version, project_id, definition - 'steps',
		       COALESCE(version_id, ''), COALESCE(created_by, ''), COALESCE(updated_by, ''), created_at`

func scanPipelineVersion(row scanTarget) (*domain.PipelineVersion, error) {
	var v domain.PipelineVersion
	var d domain.PipelineDefinition
	if err := row.Scan(&v.ID, &v.PipelineID, &v.Version, &v.ProjectID, &d, &v.VersionID, &v.CreatedBy, &v.UpdatedBy, &v.CreatedAt); err != nil {
		return nil, err
	}
	v.Name, v.Slug, v.Description, v.Enabled = d.Name, d.Slug, d.Description, d.Enabled
	v.TimeoutSecs, v.MaxConcurrentRuns, v.MaxParallelSteps = d.TimeoutSecs, d.MaxConcurrentRuns, d.MaxParallelSteps
	v.Cron, v.CronTimezone, v.CronOverlapPolicy = d.Cron, d.CronTimezone, d.CronOverlapPolicy
	v.UndoOnFailure = d.UndoOnFailure
	return &v, nil
}

// ListPipelineVersions returns the versions of a pipeline, newest first.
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
		SELECT ` + pipelineVersionColumns + `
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
		v, err := scanPipelineVersion(rows)
		if err != nil {
			return nil, fmt.Errorf("scan pipeline version: %w", err)
		}
		versions = append(versions, *v)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline versions rows: %w", err)
	}
	return versions, nil
}

// GetPipelineVersion retrieves a pipeline version by version number.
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
		SELECT ` + pipelineVersionColumns + `
		FROM pipeline_versions
		WHERE pipeline_id = $1 AND version = $2`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}

	v, err := scanPipelineVersion(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineNotFound
		}
		return nil, fmt.Errorf("get pipeline version: %w", err)
	}
	return v, nil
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
		SELECT ` + pipelineVersionColumns + `
		FROM pipeline_versions
		WHERE pipeline_id = $1 AND version_id = $2` + within

	v, err := scanPipelineVersion(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineVersionNotFound
		}
		return nil, fmt.Errorf("get pipeline version by version_id: %w", err)
	}
	return v, nil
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
		SELECT sr.id, s.step
		FROM pipeline_step_runs sr
		JOIN runs w ON w.id = sr.pipeline_run_id AND w.kind = 'pipeline'
		`+stepOfRun("w", "sr")+`
		WHERE sr.id = ANY($1::uuid[])`, stepRunIDs)
	if err != nil {
		return nil, fmt.Errorf("list retry settings of steps: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var step domain.PipelineStep
		if err := rows.Scan(&id, &step); err != nil {
			return nil, fmt.Errorf("list retry settings of steps: %w", err)
		}
		settings[id] = &domain.PipelineStep{
			StepRef:          step.StepRef,
			RetryMaxAttempts: step.RetryMaxAttempts, RetryBackoff: step.RetryBackoff,
			RetryInitialDelaySecs: step.RetryInitialDelaySecs, RetryMaxDelaySecs: step.RetryMaxDelaySecs,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list retry settings of steps: %w", err)
	}
	return settings, nil
}

// stepOfRun joins, as s.step, the JSON of the step a step run executes: from the version its run is pinned
// to. run is the alias of the pipeline run in runs, stepRun that of the step run.
func stepOfRun(run, stepRun string) string {
	return `JOIN pipeline_versions v ON v.pipeline_id = ` + run + `.definition_id AND v.version = ` + run + `.job_version
		JOIN LATERAL jsonb_array_elements(v.definition -> 'steps') s(step) ON s.step ->> 'step_ref' = ` + stepRun + `.step_ref`
}
