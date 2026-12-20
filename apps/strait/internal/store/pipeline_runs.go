package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// cronFireRunIndex is the unique index on the fire key of cron pipeline runs.
const cronFireRunIndex = "idx_runs_pipeline_cron_fire"

// cronFireTag is the tag of a cron pipeline run that holds its fire key.
const cronFireTag = "cron_fire_key"

// pipelineRunArgs is how many parameters the insert of a pipeline run has without those of its steps.
const pipelineRunArgs = 26

// CreatePipelineRun writes a pipeline run with no steps. A run that is to do
// something comes from CreatePipelineRunBootstrap.
func (q *Queries) CreatePipelineRun(ctx context.Context, run *domain.PipelineRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineRun")
	defer span.End()
	return q.insertPipelineRun(ctx, run, nil)
}

// insertPipelineRun writes a pipeline run with its step runs, its event and its
// timeout timer in one statement, so that a run is never seen without its steps.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One insert with the defaults and encodings of its columns.
func (q *Queries) insertPipelineRun(ctx context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun) error {
	q = q.forRecord(ctx, run.ProjectID)
	if run.ID == "" {
		run.ID = uuid.Must(uuid.NewV7()).String()
	}
	if run.Status == "" {
		run.Status = domain.WfStatusRunning
	}
	if run.TriggeredBy == "" {
		run.TriggeredBy = domain.TriggerManual
	}
	if run.PipelineVersion == 0 {
		run.PipelineVersion = 1
	}
	var overridesJSON []byte
	if len(run.StepOverrides) > 0 {
		var marshalErr error
		overridesJSON, marshalErr = json.Marshal(run.StepOverrides)
		if marshalErr != nil {
			return fmt.Errorf("create pipeline run: marshal step overrides: %w", marshalErr)
		}
	}

	tagsJSON := []byte("{}")
	if len(run.Tags) > 0 {
		var marshalErr error
		tagsJSON, marshalErr = json.Marshal(run.Tags)
		if marshalErr != nil {
			return fmt.Errorf("create pipeline run: marshal tags: %w", marshalErr)
		}
	}

	run.TraceID = domain.TraceID(run.TraceContext[traceparentKey])
	var traceContextJSON []byte
	if len(run.TraceContext) > 0 {
		var marshalErr error
		traceContextJSON, marshalErr = json.Marshal(run.TraceContext)
		if marshalErr != nil {
			return fmt.Errorf("create pipeline run: marshal trace_context: %w", marshalErr)
		}
	}

	// The run holds the row of its pipeline, as a foreign key would: a pipeline that is being deleted
	// takes no run.
	asked := ""
	if len(run.Asked) > 0 {
		// The last parameter: after those of the steps, if there are any.
		place := pipelineRunArgs + 1
		if len(stepRuns) > 0 {
			place += len(stepRunArrays(stepRuns))
		}
		asked = "'asked', $" + strconv.Itoa(place) + "::jsonb, "
	}
	query := `
		WITH pipeline AS (
			SELECT environment_id FROM pipelines WHERE id = $2 FOR KEY SHARE
		),
		created AS (
			INSERT INTO runs AS r (
				id, kind, definition_id, project_id, state, triggered_by, payload,
				job_version, max_parallel_steps, error, started_at, finished_at, deadline_at,
				replay_of_run_id, parent_run_id, pipeline_step_run_id,
				tags, pipeline_version_id, created_by, trace_context, step_overrides,
				expected_completion_at, environment_id, failure_reason, schedule_id, schedule_name
			)
			SELECT $1, 'pipeline', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::uuid, $14::uuid, $15::uuid,
				$16::jsonb, $17, $18, $19::jsonb, $20::jsonb, $21,
				COALESCE(
					pipeline.environment_id,
					NULLIF($22::text, '')::uuid,
					(SELECT p.environment_id FROM runs p WHERE p.id = $14 AND p.kind = 'pipeline')),
				NULLIF($24::text, ''), $25::uuid, $26::text
			FROM pipeline
			RETURNING ` + pipelineRunEventColumns + `, r.deadline_at
		),
		event AS (` + pipelineRunEvents(topicPipelineRunCreated, "created", asked) + `),
		waits AS (
			INSERT INTO pipeline_undo_waits (run_id, project_id, waits_for_undo_of)
			SELECT id, project_id, $23::uuid FROM created WHERE $23::uuid IS NOT NULL
		),
		timer AS (` + timerInsert(`SELECT 'pipeline_timeout', id::text, project_id, environment_id, deadline_at
			FROM created WHERE deadline_at IS NOT NULL AND ($23::uuid IS NULL OR started_at IS NOT NULL)`) + `)`
	if len(stepRuns) > 0 {
		query += `,
		steps AS (` + insertStepRunsOfCreated + `)`
	}
	query += `
		SELECT created_at FROM created`

	args := []any{
		run.ID,
		run.PipelineID,
		run.ProjectID,
		run.Status,
		run.TriggeredBy,
		dbscan.NilIfEmptyRawMessage(run.Payload),
		run.PipelineVersion,
		run.MaxParallelSteps,
		dbscan.NilIfEmptyString(run.Error),
		run.StartedAt,
		run.FinishedAt,
		run.ExpiresAt,
		dbscan.NilIfEmptyString(run.RetryOfRunID),
		dbscan.NilIfEmptyString(run.ParentPipelineRunID),
		dbscan.NilIfEmptyString(run.ParentStepRunID),
		tagsJSON,
		dbscan.NilIfEmptyString(run.PipelineVersionID),
		dbscan.NilIfEmptyString(run.CreatedBy),
		traceContextJSON,
		overridesJSON,
		run.ExpectedCompletionAt,
		callerEnvironment(ctx),
		dbscan.NilIfEmptyString(run.WaitsForUndoOf),
		string(run.FailureReason),
		dbscan.NilIfEmptyString(run.ScheduleID),
		dbscan.NilIfEmptyString(run.ScheduleName),
	}
	if len(stepRuns) > 0 {
		args = append(args, stepRunArrays(stepRuns)...)
	}
	if asked != "" {
		args = append(args, []byte(run.Asked))
	}
	err := q.db.QueryRow(ctx, query, args...).Scan(&run.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("create pipeline run: %w", ErrPipelineNotFound)
	}
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == cronFireRunIndex {
			return fmt.Errorf("create pipeline run: %w", domain.ErrCronFireAlreadyRun)
		}
		return fmt.Errorf("create pipeline run: %w", err)
	}

	return nil
}

// insertStepRunsOfCreated inserts the step runs of the pipeline run in the CTE created, from the
// arrays of stepRunArrays.
const insertStepRunsOfCreated = `
			INSERT INTO pipeline_step_runs (
				id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
				deps_completed, deps_required, output, error, started_at, finished_at, attempt, advanced, output_ref
			)
			SELECT s.id, created.id, s.step_id, s.ref, s.job_run_id, s.status,
				s.deps_completed, s.deps_required, s.output::jsonb, s.error, s.started_at, s.finished_at, s.attempt, s.advanced, s.output_ref::jsonb
			FROM created, unnest($27::uuid[], $28::uuid[], $29::text[], $30::uuid[], $31::text[], $32::integer[], $33::integer[],
				$34::text[], $35::text[], $36::timestamptz[], $37::timestamptz[], $38::integer[], $39::boolean[], $40::text[])
				AS s(id, step_id, ref, job_run_id, status, deps_completed, deps_required, output, error,
					started_at, finished_at, attempt, advanced, output_ref)`

// stepRunArrays returns the step runs as one array for each column, with the defaults of
// CreatePipelineStepRun.
func stepRunArrays(stepRuns []domain.PipelineStepRun) []any {
	n := len(stepRuns)
	ids, stepIDs, refs, jobRunIDs := make([]string, n), make([]string, n), make([]string, n), make([]*string, n)
	statuses, completed, required := make([]string, n), make([]int, n), make([]int, n)
	outputs, outputRefs, errs := make([]*string, n), make([]*string, n), make([]*string, n)
	started, finished := make([]*time.Time, n), make([]*time.Time, n)
	attempts, advanced := make([]int, n), make([]bool, n)
	for i := range stepRuns {
		sr := &stepRuns[i]
		ids[i] = lo.CoalesceOrEmpty(sr.ID, uuid.Must(uuid.NewV7()).String())
		stepIDs[i], refs[i] = sr.PipelineStepID, sr.StepRef
		jobRunIDs[i], errs[i] = lo.EmptyableToPtr(sr.JobRunID), lo.EmptyableToPtr(sr.Error)
		statuses[i] = string(lo.CoalesceOrEmpty(sr.Status, domain.StepPending))
		completed[i], required[i] = sr.DepsCompleted, sr.DepsRequired
		if len(sr.Output) > 0 {
			outputs[i] = new(string(sr.Output))
		}
		outputRefs[i] = valueRefText(sr.OutputRef)
		started[i], finished[i] = sr.StartedAt, sr.FinishedAt
		attempts[i], advanced[i] = max(sr.Attempt, 1), sr.Counted
	}
	return []any{ids, stepIDs, refs, jobRunIDs, statuses, completed, required, outputs, errs, started, finished, attempts, advanced, outputRefs}
}

// The index states of the pipeline runs that have not ended, of all of them, and of those that have. The indexes of
// runs name index_state and never state, which a claim writes, so a statement that looks pipeline
// runs up by their state compares these.
const (
	pipelineRunOpenIndexStates  = `('pipeline_running', 'pipeline_paused')`
	pipelineRunIndexStates      = `ARRAY['pipeline_running', 'pipeline_paused', 'pipeline_completed', 'pipeline_failed', 'pipeline_timed_out', 'pipeline_canceled']`
	pipelineRunFinalIndexStates = `('pipeline_completed', 'pipeline_failed', 'pipeline_timed_out', 'pipeline_canceled')`
)

// pipelineRunColumns is what scanPipelineRun reads of a pipeline run, read from runs as r. Only the
// retry of another run can wait for an undo. The undo setting is not here: it belongs to the pipeline
// version, and the end of a failed run is what asks for it.
const pipelineRunColumns = `r.id, r.definition_id, r.project_id, r.state, r.triggered_by, r.payload,
	r.job_version, COALESCE(r.max_parallel_steps, 0), r.error, r.started_at, r.finished_at, r.deadline_at,
	r.replay_of_run_id, r.parent_run_id, r.pipeline_step_run_id, r.created_at, r.tags, r.pipeline_version_id,
	r.created_by, r.trace_context, r.step_overrides, r.expected_completion_at,
	COALESCE(r.environment_id::text, ''), r.undo_state, r.failure_reason,
	CASE WHEN r.replay_of_run_id IS NOT NULL
	     THEN (SELECT u.waits_for_undo_of FROM pipeline_undo_waits u WHERE u.run_id = r.id) END,
	COALESCE(r.schedule_id::text, ''), COALESCE(r.schedule_name, '')`

// pipelineRunSelect reads the columns of scanPipelineRun of the pipeline runs a condition on r adds.
const pipelineRunSelect = `SELECT ` + pipelineRunColumns + `
		FROM runs r
		WHERE r.kind = 'pipeline'`

func (q *Queries) GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRun")
	defer span.End()

	query := pipelineRunSelect + ` AND r.id = $1`

	run, err := scanPipelineRun(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineRunNotFound
		}
		return nil, fmt.Errorf("get pipeline run: %w", err)
	}

	return run, nil
}

func (q *Queries) GetPipelineRunWithCacheVersion(ctx context.Context, id string) (*domain.PipelineRun, int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunWithCacheVersion")
	defer span.End()

	query := `
		SELECT ` + pipelineRunColumns + `, (extract(epoch FROM r.updated_at) * 1000000)::bigint
		FROM runs r
		WHERE r.id = $1 AND r.kind = 'pipeline'`

	run, err := scanPipelineRunWithCacheVersion(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, ErrPipelineRunNotFound
		}
		return nil, 0, fmt.Errorf("get pipeline run with cache version: %w", err)
	}

	return run, run.CacheVersion, nil
}

func (q *Queries) ListPipelineRuns(ctx context.Context, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRuns")
	defer span.End()

	return q.listRunsOfPipeline(ctx, pipelineID, "", "", limit, cursor)
}

// ListPipelineRunsScoped lists the runs of one pipeline the scope can see,
// newest first. A pipeline of the whole project has runs in several
// environments, so an environment-bound scope filters the runs themselves.
func (q *Queries) ListPipelineRunsScoped(ctx context.Context, scope TenantScope, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs: %w", err)
	}
	return q.listRunsOfPipeline(ctx, pipelineID, projectID, environmentID, limit, cursor)
}

// listRunsOfPipeline reads the runs of a pipeline, of one project when projectID
// is not empty.
func (q *Queries) listRunsOfPipeline(ctx context.Context, pipelineID, projectID, environmentID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	args := sqlArgs{pipelineID}
	inProject := ""
	if projectID != "" {
		inProject = " AND r.project_id = " + args.add(projectID)
	}
	query := pipelineRunSelect + ` AND r.definition_id = $1` + inProject + inEnvironment(&args, "r.environment_id", environmentID) +
		keysetAfter(&args, cursor, "r.created_at", "r.id", newestFirst) +
		keysetOrder("r.created_at", "r.id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, limit)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipeline runs scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline runs rows: %w", err)
	}

	return runs, nil
}

// ListPipelineRunsByProjectScoped lists the pipeline runs of the project, newest first, optionally
// of one status. A soft-deleted project lists none.
func (q *Queries) ListPipelineRunsByProjectScoped(ctx context.Context, scope TenantScope, status *domain.PipelineRunStatus, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsByProjectScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by project: %w", err)
	}

	args := sqlArgs{projectID}
	states := pipelineRunIndexStates
	if status != nil {
		states = "ARRAY['pipeline_' || " + args.add(*status) + "::text]"
	}
	rows, err := q.db.Query(ctx, pipelineRunPageSQL(states, inEnvironment(&args, "environment_id", environmentID), &args, cursor, limit), args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by project: %w", err)
	}
	return collectList(rows, "list pipeline runs by project", limit, scanPipelineRun)
}

// pipelineRunPageSQL is one page, newest first, of the pipeline runs of the live project bound to $1
// that are in one of states and match where. The index of runs by project and creation time holds the
// job runs too, which a project can have many more of, so the page is made of the newest runs of each
// state, read from the index that names the state.
func pipelineRunPageSQL(states, where string, args *sqlArgs, cursor *domain.PageCursor, limit int) string {
	after := keysetAfter(args, cursor, "created_at", "id", newestFirst)
	page := keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)
	return pipelineRunSelect + ` AND r.id = ANY(ARRAY(
			SELECT id FROM (
				SELECT newest.id, newest.created_at
				FROM unnest(` + states + `) AS s(name)
				CROSS JOIN LATERAL (
					SELECT id, created_at FROM runs
					WHERE kind = 'pipeline' AND project_id = $1 AND index_state = s.name AND ` + liveProject("$1") + where + after + page + `
				) newest
			) found` + page + `
		))` + keysetOrder("r.created_at", "r.id", newestFirst)
}

func (q *Queries) UpdatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdatePipelineRunStatus")
	defer span.End()

	return q.updatePipelineRunStatus(ctx, id, from, to, fields, "")
}

// UpdatePipelineRunStatusScoped is UpdatePipelineRunStatus for a pipeline run of the project. A run
// outside the project is ErrPipelineRunNotFound.
func (q *Queries) UpdatePipelineRunStatusScoped(ctx context.Context, scope ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdatePipelineRunStatusScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update pipeline run status: %w", err)
	}
	return q.updatePipelineRunStatus(ctx, id, from, to, fields, projectID)
}

// updatePipelineRunStatus moves a pipeline run. A projectID holds the move to that live project,
// in the statement itself; "" is the engine's own call by id.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // One fenced move and the reasons it can match no row.
func (q *Queries) updatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any, projectID string) error {
	if err := domain.ValidatePipelineTransition(from, to); err != nil {
		return fmt.Errorf("invalid pipeline status transition: %w", err)
	}

	//nolint:goconst // SEC-066 reads the allowlist keys as literals.
	allowedColumns := map[string]struct{}{
		"triggered_by":           {},
		"payload":                {},
		"error":                  {},
		"started_at":             {},
		"finished_at":            {},
		"expires_at":             {},
		"expected_completion_at": {},
		"failure_reason":         {},
	}

	setClauses := []string{"state = $1"}
	args := []any{to, id, from}
	param := 4

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if _, ok := allowedColumns[key]; !ok {
			return &domain.FieldError{Field: key}
		}

		value := fields[key]
		if raw, ok := value.(json.RawMessage); ok {
			value = dbscan.NilIfEmptyRawMessage(raw)
		}
		if key == fieldError {
			if text, ok := value.(string); ok {
				value = dbscan.NilIfEmptyString(text)
			}
		}

		column := key
		if key == "expires_at" {
			column = "deadline_at"
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", column, param))
		args = append(args, value)
		param++
	}

	within, probeArgs := "", []any{id}
	if projectID != "" {
		args = append(args, projectID)
		placeholder := "$" + strconv.Itoa(param)
		within = " AND r.project_id = " + placeholder + " AND " + liveProject(placeholder)
		probeArgs = append(probeArgs, projectID)
	}
	// The event is the outer statement, so its count is that of the runs moved.
	query := `WITH moved AS (
			UPDATE runs r SET ` + strings.Join(setClauses, ", ") + ` WHERE r.id = $2 AND r.kind = 'pipeline' AND r.state = $3` + within + `
			RETURNING ` + pipelineRunEventColumns + `
		)
		` + pipelineRunEvents(topicPipelineRunStateChanged, "moved", "'from', $3::text, "+pipelineRunEndFields)

	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update pipeline run status: %w", err)
	}

	if tag.RowsAffected() == 0 {
		var currentStatus domain.PipelineRunStatus
		probe := "SELECT state FROM runs WHERE id = $1 AND kind = 'pipeline'"
		if projectID != "" {
			probe += " AND project_id = $2 AND " + liveProject("$2")
		}
		err := q.db.QueryRow(ctx, probe, probeArgs...).Scan(&currentStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrPipelineRunNotFound
			}
			return fmt.Errorf("checking current pipeline status: %w", err)
		}
		if currentStatus == to {
			return nil // idempotent: already in target state
		}
		return fmt.Errorf("%w: id %s from %s", ErrPipelineRunStatusConflict, id, from)
	}

	return nil
}

// PipelineRunHeld is a pipeline run the caller holds the lock of, with the status it read.
type PipelineRunHeld struct {
	ID     string
	Status domain.PipelineRunStatus
}

// CompleteFinishedPipelineRuns completes the pipeline runs of the project that have nothing left to
// do, in one statement however many there are, and returns their ids. A run is completed when it is
// still in the status given, no step of it is open and none failed or was canceled, and it is not the child of
// another run, so the answer to "did this step end its pipeline" needs no read of its own. A run
// that is not in the result is left as it was: the caller decides it the way it would a single run,
// with the failure policy of its steps and its parent.
func (q *Queries) CompleteFinishedPipelineRuns(ctx context.Context, scope ProjectScope, runs []PipelineRunHeld, finishedAt time.Time) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteFinishedPipelineRuns")
	defer span.End()

	if len(runs) == 0 {
		return nil, nil
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
	}
	ids := make([]string, len(runs))
	statuses := make([]string, len(runs))
	for i, run := range runs {
		if err := domain.ValidatePipelineTransition(run.Status, domain.WfStatusCompleted); err != nil {
			return nil, fmt.Errorf("invalid pipeline status transition: %w", err)
		}
		ids[i], statuses[i] = run.ID, string(run.Status)
	}
	rows, err := q.db.Query(ctx, `
		WITH held AS (
			SELECT * FROM unnest($1::uuid[], $2::text[]) AS h(id, from_state)
		),
		moved AS (
			UPDATE runs r
			SET state = 'completed', finished_at = $3
			FROM held h
			WHERE r.id = h.id AND r.kind = 'pipeline' AND r.state = h.from_state
			  AND r.project_id = $4 AND `+liveProject("$4")+`
			  AND r.parent_run_id IS NULL
			  AND NOT EXISTS (
				SELECT 1 FROM pipeline_step_runs s
				WHERE s.pipeline_run_id = r.id AND s.status NOT IN ('completed', 'skipped'))
			RETURNING `+pipelineRunEventColumns+`, h.from_state
		),
		event AS (`+pipelineRunEvents(topicPipelineRunStateChanged, "moved", "'from', w.from_state, "+pipelineRunEndFields)+`)
		SELECT id FROM moved`, ids, statuses, finishedAt, projectID)
	if err != nil {
		return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
	}
	defer rows.Close()
	completed := make([]string, 0, len(runs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan completed pipeline run: %w", err)
		}
		completed = append(completed, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
	}
	return completed, nil
}

// GetPipelineRunsByParent returns all child pipeline runs for a given parent pipeline run.
func (q *Queries) GetPipelineRunsByParent(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunsByParent")
	defer span.End()

	return q.getPipelineRunsByParent(ctx, parentPipelineRunID, "")
}

// GetPipelineRunsByParentScoped is GetPipelineRunsByParent for child runs of the project.
func (q *Queries) GetPipelineRunsByParentScoped(ctx context.Context, scope ProjectScope, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunsByParentScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline runs by parent: %w", err)
	}
	return q.getPipelineRunsByParent(ctx, parentPipelineRunID, projectID)
}

// getPipelineRunsByParent lists the child runs of a pipeline run. A projectID holds them to that
// project.
func (q *Queries) getPipelineRunsByParent(ctx context.Context, parentPipelineRunID, projectID string) ([]domain.PipelineRun, error) {
	args := sqlArgs{parentPipelineRunID}
	query := pipelineRunSelect + ` AND r.parent_run_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND r.project_id = " + project + " AND " + liveProject(project)
	}
	query += `
		ORDER BY r.created_at ASC
		LIMIT 10000`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get pipeline runs by parent: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, 8)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get pipeline runs by parent scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get pipeline runs by parent rows: %w", err)
	}

	return runs, nil
}

func scanPipelineRun(scanner scanTarget) (*domain.PipelineRun, error) {
	return scanPipelineRunFields(scanner, false)
}

func scanPipelineRunWithCacheVersion(scanner scanTarget) (*domain.PipelineRun, error) {
	return scanPipelineRunFields(scanner, true)
}

func scanPipelineRunFields(scanner scanTarget, includeCacheVersion bool) (*domain.PipelineRun, error) {
	dest, finish := pipelineRunScan(includeCacheVersion)
	if err := scanner.Scan(dest...); err != nil {
		return nil, err
	}
	return finish()
}

// pipelineRunScan returns the destinations of the columns of a pipeline run and the function that
// builds the run once they hold a row, so that a row with more columns than the run's can be
// scanned in one call.
//
//nolint:maintidx,gocognit // One variable and one destination per column of the row, and one decode per JSON column.
func pipelineRunScan(includeCacheVersion bool) (dest []any, finish func() (*domain.PipelineRun, error)) {
	var run domain.PipelineRun
	var payload []byte
	var tagsJSON []byte
	var runError *string
	var startedAt *time.Time
	var finishedAt *time.Time
	var expiresAt *time.Time
	var retryOfRunID *string
	var parentPipelineRunID *string
	var parentStepRunID *string
	var pipelineVersionID *string
	var createdBy *string
	var traceContextJSON []byte
	var overridesJSON []byte
	var expectedCompletionAt *time.Time
	var undoState *domain.UndoState
	var waitsForUndoOf *string
	dest = []any{
		&run.ID,
		&run.PipelineID,
		&run.ProjectID,
		&run.Status,
		&run.TriggeredBy,
		&payload,
		&run.PipelineVersion,
		&run.MaxParallelSteps,
		&runError,
		&startedAt,
		&finishedAt,
		&expiresAt,
		&retryOfRunID,
		&parentPipelineRunID,
		&parentStepRunID,
		&run.CreatedAt,
		&tagsJSON,
		&pipelineVersionID,
		&createdBy,
		&traceContextJSON,
		&overridesJSON,
		&expectedCompletionAt,
		&run.EnvironmentID,
		&undoState,
		&run.FailureReason,
		&waitsForUndoOf,
		&run.ScheduleID,
		&run.ScheduleName,
	}
	if includeCacheVersion {
		dest = append(dest, &run.CacheVersion)
	}

	return dest, func() (*domain.PipelineRun, error) {
		run.Payload = payload
		run.Error = lo.FromPtr(runError)
		run.RetryOfRunID = lo.FromPtr(retryOfRunID)
		run.ParentPipelineRunID = lo.FromPtr(parentPipelineRunID)
		run.ParentStepRunID = lo.FromPtr(parentStepRunID)
		run.StartedAt = startedAt
		run.FinishedAt = finishedAt
		run.ExpiresAt = expiresAt
		if len(tagsJSON) > 0 && string(tagsJSON) != "{}" {
			if err := json.Unmarshal(tagsJSON, &run.Tags); err != nil {
				return nil, err
			}
		}
		run.PipelineVersionID = lo.FromPtr(pipelineVersionID)
		run.CreatedBy = lo.FromPtr(createdBy)
		if len(traceContextJSON) > 0 && string(traceContextJSON) != "{}" {
			if err := json.Unmarshal(traceContextJSON, &run.TraceContext); err != nil {
				return nil, err
			}
			run.TraceID = domain.TraceID(run.TraceContext[traceparentKey])
		}
		if len(overridesJSON) > 0 {
			if err := json.Unmarshal(overridesJSON, &run.StepOverrides); err != nil {
				return nil, fmt.Errorf("unmarshal step overrides: %w", err)
			}
		}
		run.ExpectedCompletionAt = expectedCompletionAt
		run.UndoState = lo.FromPtr(undoState)
		run.WaitsForUndoOf = lo.FromPtr(waitsForUndoOf)

		return &run, nil
	}
}

// CreatePipelineRunBootstrap writes a running pipeline run and its step runs in
// one statement. With maxRunning above 0 it refuses the run with
// domain.ErrPipelineRunLimit when the pipeline already has that many running:
// the count and the insert are made under one lock, so two callers cannot both
// take the last place. A run that waits for an undo is stored without a start
// time, and StartRunsHeldByUndo starts it.
//
//nolint:gocognit // The locks and the insert stay together, so their order reads top to bottom.
func (q *Queries) CreatePipelineRunBootstrap(ctx context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, startedAt time.Time, maxRunning int) error {
	q = q.forRecord(ctx, run.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineRunBootstrap")
	defer span.End()

	run.Status, run.StartedAt = domain.WfStatusRunning, &startedAt
	if run.WaitsForUndoOf != "" {
		run.StartedAt = nil
	}
	create := func(q *Queries) error {
		if err := q.insertPipelineRun(ctx, run, stepRuns); err != nil {
			return fmt.Errorf("create pipeline run bootstrap: %w", err)
		}
		return q.takeCarriedOutputs(ctx, run.ProjectID, stepRuns)
	}
	carries := slices.ContainsFunc(stepRuns, func(sr domain.PipelineStepRun) bool { return sr.OutputRef != nil })
	fire, scheduled := scheduleFireOf(ctx, run.Tags[cronFireTag])
	if maxRunning <= 0 && !carries && !scheduled {
		return create(q)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return noTxSupportError("create pipeline run with a run limit, large outputs or a schedule")
	}
	return q.withTx(ctx, func(txQ *Queries) error {
		if maxRunning > 0 {
			if err := txQ.takePipelineRunPlace(ctx, run, maxRunning); err != nil {
				return err
			}
		}
		if scheduled {
			if err := txQ.holdPipelineFire(ctx, run, fire); err != nil {
				return err
			}
		}
		return create(txQ)
	})
}

// holdPipelineFire holds the pipeline and then the schedule of a fire until the transaction ends, and names the
// schedule on the run.
func (q *Queries) holdPipelineFire(ctx context.Context, run *domain.PipelineRun, fire ScheduleFire) error {
	var id string
	err := q.db.QueryRow(ctx, `SELECT id::text FROM pipelines WHERE id = $1 AND project_id = $2 FOR KEY SHARE`,
		run.PipelineID, run.ProjectID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("hold pipeline of schedule: %w", ErrPipelineNotFound)
	}
	if err != nil {
		return fmt.Errorf("hold pipeline of schedule: %w", err)
	}
	run.ScheduleID, run.ScheduleName = fire.ScheduleID, fire.Name
	return q.holdScheduleFire(ctx, run.ProjectID, fire)
}

// takeCarriedOutputs makes the step runs of a retry own the outputs they share with the steps of the original
// run. It refuses, with ErrBlobNotFound, an output whose step was deleted.
func (q *Queries) takeCarriedOutputs(ctx context.Context, projectID string, stepRuns []domain.PipelineStepRun) error {
	var takes []ValueTake
	for i := range stepRuns {
		if sr := &stepRuns[i]; sr.OutputRef != nil {
			takes = append(takes, ValueTake{
				Owner: StepValueOwner(projectID, sr.ID), From: StepValueOwner(projectID, sr.OutputFrom), Ref: *sr.OutputRef,
			})
		}
	}
	if err := TakeEachBigValue(ctx, q.boundTo(projectID).db, takes); err != nil {
		return fmt.Errorf("take outputs of completed steps: %w", err)
	}
	return nil
}

// takePipelineRunPlace holds the pipeline's run-limit lock until the
// transaction ends and refuses run when maxRunning runs are running.
func (q *Queries) takePipelineRunPlace(ctx context.Context, run *domain.PipelineRun, maxRunning int) error {
	scope, err := NewProjectScope(run.ProjectID)
	if err != nil {
		return fmt.Errorf("lock pipeline run limit: %w", err)
	}
	running, err := q.lockRunningPipelineRuns(ctx, scope, run.PipelineID)
	if err != nil {
		return err
	}
	if running >= maxRunning {
		return domain.PipelineRunLimitReached(run.PipelineID, maxRunning)
	}
	return nil
}

// lockRunningPipelineRuns takes the pipeline's run-limit lock for the rest of the
// transaction and returns how many of its runs are running. The count is a
// statement after the lock, so it sees the run of whoever held the lock before.
func (q *Queries) lockRunningPipelineRuns(ctx context.Context, scope ProjectScope, pipelineID string) (int, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("lock pipeline run limit: %w", err)
	}
	if err := q.lockRunLimits(ctx, []string{pipelineID}); err != nil {
		return 0, err
	}
	var running int
	if err := q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM runs WHERE kind = 'pipeline' AND project_id = $1 AND definition_id = $2 AND index_state = 'pipeline_running'`,
		projectID, pipelineID,
	).Scan(&running); err != nil {
		return 0, fmt.Errorf("count running pipeline runs: %w", err)
	}
	return running, nil
}

// LockPipelineRunLimits takes the run limit locks of the pipelines until the
// transaction ends, in the order given. A caller that starts runs of several
// pipelines in one transaction takes them all with it first, so that every such
// caller takes them in one order (specs/bulk-replay).
func (q *Queries) LockPipelineRunLimits(ctx context.Context, scope ProjectScope, pipelineIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRunLimits")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock pipeline run limit: %w", err)
	}
	return q.lockRunLimits(ctx, pipelineIDs)
}

func (q *Queries) lockRunLimits(ctx context.Context, pipelineIDs []string) error {
	if _, err := q.db.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended('pipeline-run-limit:' || w.id, 0)) FROM unnest($1::text[]) AS w(id)`,
		pipelineIDs); err != nil {
		return fmt.Errorf("lock pipeline run limit: %w", err)
	}
	return nil
}

func (q *Queries) ListStalledPipelineRuns(ctx context.Context, threshold time.Duration) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStalledPipelineRuns")
	defer span.End()

	query := pipelineRunSelect + `
		  AND r.index_state = 'pipeline_running'
		  AND r.started_at IS NOT NULL
		  AND r.started_at < NOW() - ($1::interval)
		  AND NOT EXISTS (
			SELECT 1 FROM pipeline_step_runs sr
			WHERE sr.pipeline_run_id = r.id
			  AND sr.status = 'running'
		  )
		ORDER BY r.started_at ASC
		LIMIT 200`

	interval := fmt.Sprintf("%f seconds", threshold.Seconds())
	rows, err := q.db.Query(ctx, query, interval)
	if err != nil {
		return nil, fmt.Errorf("list stalled pipeline runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, 16)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list stalled pipeline runs scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list stalled pipeline runs rows: %w", err)
	}
	return runs, nil
}

// ListPipelineRunsByTagScoped lists the pipeline runs of the project that carry the tag, newest
// first. An empty tagValue matches any value of the key.
func (q *Queries) ListPipelineRunsByTagScoped(ctx context.Context, scope TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsByTagScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by tag: %w", err)
	}

	args := sqlArgs{projectID, tagKey}
	tagged := " AND tags ? $2"
	if tagValue != "" {
		tagged = " AND tags ->> $2 = " + args.add(tagValue)
	}
	tagged += inEnvironment(&args, "environment_id", environmentID)
	rows, err := q.db.Query(ctx, pipelineRunPageSQL(pipelineRunIndexStates, tagged, &args, cursor, limit), args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by tag: %w", err)
	}
	return collectList(rows, "list pipeline runs by tag", limit, scanPipelineRun)
}

// CountActivePipelineRunsByVersion returns the number of non-terminal pipeline runs for a specific version.
func (q *Queries) CountActivePipelineRunsByVersion(ctx context.Context, pipelineID, versionID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountActivePipelineRunsByVersion")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM runs
		WHERE kind = 'pipeline'
		  AND definition_id = $1
		  AND pipeline_version_id = $2
		  AND index_state IN `+pipelineRunOpenIndexStates, pipelineID, versionID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active pipeline runs by version: %w", err)
	}
	return count, nil
}

// ActiveVersion represents a pipeline version with active run counts.
type ActiveVersion struct {
	VersionID string `json:"version_id"`
	Version   int    `json:"version"`
	Running   int    `json:"running"`
	Paused    int    `json:"paused"`
	Total     int    `json:"total"`
}

// ListActivePipelineVersions groups active pipeline runs by version with status counts.
func (q *Queries) ListActivePipelineVersions(ctx context.Context, pipelineID string) ([]ActiveVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListActivePipelineVersions")
	defer span.End()

	return q.listActivePipelineVersions(ctx, pipelineID, "")
}

// ListActivePipelineVersionsScoped is ListActivePipelineVersions for the runs of a pipeline of the
// project.
func (q *Queries) ListActivePipelineVersionsScoped(ctx context.Context, scope ProjectScope, pipelineID string) ([]ActiveVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListActivePipelineVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list active pipeline versions: %w", err)
	}
	return q.listActivePipelineVersions(ctx, pipelineID, projectID)
}

// listActivePipelineVersions groups the active runs of a pipeline by version. A projectID holds the
// runs to that project.
func (q *Queries) listActivePipelineVersions(ctx context.Context, pipelineID, projectID string) ([]ActiveVersion, error) {
	within := ""
	args := []any{pipelineID}
	if projectID != "" {
		within = " AND project_id = $2 AND " + liveProject("$2")
		args = append(args, projectID)
	}
	rows, err := q.db.Query(ctx, `
		SELECT
			COALESCE(pipeline_version_id, ''),
			job_version,
			COUNT(*) FILTER (WHERE state = 'running') AS running,
			COUNT(*) FILTER (WHERE state = 'paused') AS paused,
			COUNT(*) AS total
		FROM runs
		WHERE kind = 'pipeline'
		  AND definition_id = $1
		  AND index_state IN `+pipelineRunOpenIndexStates+within+`
		GROUP BY pipeline_version_id, job_version
		ORDER BY job_version DESC
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("list active pipeline versions: %w", err)
	}
	defer rows.Close()

	var versions []ActiveVersion
	for rows.Next() {
		var v ActiveVersion
		if err := rows.Scan(&v.VersionID, &v.Version, &v.Running, &v.Paused, &v.Total); err != nil {
			return nil, fmt.Errorf("list active pipeline versions scan: %w", err)
		}
		versions = append(versions, v)
	}
	return versions, rows.Err()
}
