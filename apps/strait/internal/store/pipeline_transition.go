package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrStepRunStarted means a step another transaction had already started or
// ended was about to be started again.
var ErrStepRunStarted = errors.New("pipeline step run already started")

// readyStepsPerRun bounds the held-back steps one transition looks at. It is
// above the sum of the resource class limits, so a freed slot finds a step.
const readyStepsPerRun = 200

const lockedPipelineRunColumns = `id, pipeline_id, project_id, status, triggered_by, payload,
	pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
	retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of`

// LockPipelineRuns locks the runs until the transaction ends and returns them.
// Every step transition of a run takes this lock first, so two steps of one run
// are never advanced at the same time. Runs are locked in id order, so two
// batches do not deadlock.
func (q *Queries) LockPipelineRuns(ctx context.Context, ids []string) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRuns")
	defer span.End()

	return q.lockPipelineRuns(ctx, `id = ANY($1::uuid[])`, ids)
}

func (q *Queries) lockPipelineRuns(ctx context.Context, where string, args ...any) ([]domain.PipelineRun, error) {
	return q.queryLockedPipelineRuns(ctx, `SELECT `+lockedPipelineRunColumns+`
		FROM pipeline_runs WHERE `+where+` ORDER BY id FOR NO KEY UPDATE`, args...)
}

// queryLockedPipelineRuns runs a locking select of lockedPipelineRunColumns.
func (q *Queries) queryLockedPipelineRuns(ctx context.Context, query string, args ...any) ([]domain.PipelineRun, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("lock pipeline runs: %w", err)
	}
	defer rows.Close()

	var runs []domain.PipelineRun
	for rows.Next() {
		run, err := scanPipelineRun(rows)
		if err != nil {
			return nil, fmt.Errorf("lock pipeline runs scan: %w", err)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock pipeline runs: %w", err)
	}
	return runs, nil
}

// LockPipelineRunTreesScoped locks the runs of ids that belong to the project, so
// an id a caller was given never locks the run of another, with every child run
// below them and every run that waits for one of them as a step, however far up.
// A child is locked before its parent, and the runs are returned in that order: a
// finishing child holds its own run when it takes its parent's, so a transaction
// that ends several runs takes them the same way and cannot deadlock with it.
// Runs at one depth are locked in id order.
func (q *Queries) LockPipelineRunTreesScoped(ctx context.Context, scope ProjectScope, ids []string) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRunTreesScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("lock pipeline runs: %w", err)
	}
	return q.lockPipelineRunTrees(ctx, true, `id = ANY($1::uuid[]) AND project_id = $2 AND `+liveProject("$2"), ids, projectID)
}

// LockPipelineRunsOfJobRunsScoped locks the pipeline runs of the project that have
// a step one of the job runs executes, and every run above them, a child before
// its parent. A transaction that then moves the job runs takes the rows in the
// order a cancel of a pipeline run does.
func (q *Queries) LockPipelineRunsOfJobRunsScoped(ctx context.Context, scope TenantScope, jobRunIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRunsOfJobRunsScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock pipeline runs of job runs: %w", err)
	}
	_, err = q.lockPipelineRunTrees(ctx, false, `id IN (
			SELECT pipeline_run_id FROM pipeline_step_runs WHERE job_run_id = ANY($1::uuid[])
		) AND project_id = $2 AND `+liveProject("$2"), jobRunIDs, projectID)
	if err != nil {
		return fmt.Errorf("lock pipeline runs of job runs: %w", err)
	}
	return nil
}

// LockPipelineRunsOfBulkCancelScoped is LockPipelineRunsOfJobRunsScoped for the job
// runs BulkCancelByFilterScoped would cancel.
func (q *Queries) LockPipelineRunsOfBulkCancelScoped(ctx context.Context, scope TenantScope, f BulkCancelFilter) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRunsOfBulkCancelScoped")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock pipeline runs of bulk cancel: %w", err)
	}
	var args sqlArgs
	where, project := f.where(&args, projectID, environmentID)
	_, err = q.lockPipelineRunTrees(ctx, false, `id IN (
			SELECT pipeline_run_id FROM pipeline_step_runs WHERE job_run_id IN (SELECT id FROM runs WHERE `+where+`)
		) AND project_id = `+project, args...)
	if err != nil {
		return fmt.Errorf("lock pipeline runs of bulk cancel: %w", err)
	}
	return nil
}

// lockPipelineRunTrees locks the runs where selects and every run above them, and
// with withChildren every run below them too. A run that is being advanced may
// start a child after the statement has read the tree, so the statement runs until
// it finds no new run: a run it holds starts none.
func (q *Queries) lockPipelineRunTrees(ctx context.Context, withChildren bool, where string, args ...any) ([]domain.PipelineRun, error) {
	children := ""
	if withChildren {
		children = `
			UNION
			SELECT c.id, c.parent_pipeline_run_id, c.project_id FROM below b
			JOIN pipeline_runs c ON c.parent_pipeline_run_id = b.run_id AND c.project_id = b.owner_id`
	}
	query := `
		WITH RECURSIVE below AS (
			SELECT id AS run_id, parent_pipeline_run_id AS parent_id, project_id AS owner_id
			FROM pipeline_runs WHERE ` + where + children + `
		),
		tree AS (
			SELECT run_id, parent_id, owner_id FROM below
			UNION
			SELECT p.id, p.parent_pipeline_run_id, p.project_id FROM tree t
			JOIN pipeline_runs p ON p.id = t.parent_id AND p.project_id = t.owner_id
		),
		ancestry AS (
			SELECT run_id, parent_id AS above, 0 AS depth FROM tree
			UNION ALL
			SELECT a.run_id, t.parent_id, a.depth + 1 FROM ancestry a
			JOIN tree t ON t.run_id = a.above
			WHERE a.depth < 1000
		),
		depths AS (SELECT run_id, max(depth) AS depth FROM ancestry GROUP BY run_id)
		SELECT ` + lockedPipelineRunColumns + `
		FROM pipeline_runs JOIN depths ON depths.run_id = pipeline_runs.id
		ORDER BY depths.depth DESC, pipeline_runs.id
		FOR NO KEY UPDATE OF pipeline_runs`

	held := 0
	for {
		runs, err := q.queryLockedPipelineRuns(ctx, query, args...)
		if err != nil || len(runs) == held {
			return runs, err
		}
		held = len(runs)
	}
}

// LockPipelineRunsOfTimers locks, in id order, the pipeline runs whose waits,
// approvals, steps or job runs the timers are about. The transaction that applies
// them takes these locks first, so it meets every other writer of those rows at
// the run.
func (q *Queries) LockPipelineRunsOfTimers(ctx context.Context, timers []Timer) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRunsOfTimers")
	defer span.End()

	var triggers, approvals, steps, jobRuns, pipelineRuns []string
	for i := range timers {
		switch id := timers[i].SubjectID; timers[i].Kind {
		case TimerSleep, TimerEventTimeout:
			triggers = append(triggers, id)
		case TimerApprovalTimeout:
			approvals = append(approvals, id)
		case TimerStepAdvance:
			steps = append(steps, id)
		case TimerRunDeadline:
			jobRuns = append(jobRuns, id)
		case TimerPipelineTimeout, TimerUndo:
			pipelineRuns = append(pipelineRuns, id)
		case TimerApprovalExpiry, TimerApprovalEscalation:
			// Their owner locks the runs of its approvals itself.
		}
	}
	// A run past its timeout ends the child runs below it, and an undo reads them,
	// so the tree of such a run is taken first, a child before its parent.
	if len(pipelineRuns) > 0 {
		if _, err := q.lockPipelineRunTrees(ctx, true, `id = ANY($1::uuid[])`, pipelineRuns); err != nil {
			return fmt.Errorf("lock pipeline runs of timers: %w", err)
		}
	}
	_, err := q.db.Exec(ctx, `
		SELECT 1 FROM pipeline_runs WHERE id IN (
			SELECT pipeline_run_id FROM event_triggers WHERE id = ANY($1::text[])
			UNION ALL
			SELECT pipeline_run_id FROM pipeline_step_approvals WHERE id = ANY($2::text[])
			UNION ALL
			SELECT pipeline_run_id FROM pipeline_step_runs WHERE id = ANY($3::uuid[])
			UNION ALL
			SELECT s.pipeline_run_id FROM runs r
			JOIN pipeline_step_runs s ON s.id = r.pipeline_step_run_id
			WHERE r.id = ANY($4::uuid[])
			UNION ALL
			SELECT unnest($5::uuid[])
		)
		ORDER BY id FOR NO KEY UPDATE`, triggers, approvals, steps, jobRuns, pipelineRuns)
	if err != nil {
		return fmt.Errorf("lock pipeline runs of timers: %w", err)
	}
	return nil
}

// LockPipelineStep locks the run of a step and returns both, or two nils when
// there is no such step. The step is read after the lock is held, in the same
// round trip.
func (q *Queries) LockPipelineStep(ctx context.Context, stepRunID string) (*domain.PipelineRun, *domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineStep")
	defer span.End()
	return q.lockStep(ctx, "id", stepRunID)
}

// LockPipelineStepByJobRunID is LockPipelineStep for the step that jobRunID
// executes.
func (q *Queries) LockPipelineStepByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineRun, *domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineStepByJobRunID")
	defer span.End()
	return q.lockStep(ctx, fieldJobRunID, jobRunID)
}

// lockStep takes the column that identifies the step, which is one of the two
// literals above and never input.
func (q *Queries) lockStep(ctx context.Context, column, value string) (*domain.PipelineRun, *domain.PipelineStepRun, error) {
	lockRun := `SELECT ` + lockedPipelineRunColumns + `
		FROM pipeline_runs
		WHERE id = (SELECT pipeline_run_id FROM pipeline_step_runs WHERE ` + column + ` = $1)
		FOR NO KEY UPDATE`
	readStep := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE ` + column + ` = $1`

	var runRow, stepRow func() pgx.Row
	if sender, ok := q.db.(interface {
		SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	}); ok {
		batch := &pgx.Batch{}
		batch.Queue(lockRun, value)
		batch.Queue(readStep, value)
		results := sender.SendBatch(ctx, batch)
		defer func() { _ = results.Close() }()
		runRow, stepRow = results.QueryRow, results.QueryRow
	} else {
		runRow = func() pgx.Row { return q.db.QueryRow(ctx, lockRun, value) }
		stepRow = func() pgx.Row { return q.db.QueryRow(ctx, readStep, value) }
	}

	run, err := scanPipelineRun(runRow())
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("lock pipeline run of step: %w", err)
	}
	step, err := scanPipelineStepRun(stepRow())
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get locked step run: %w", err)
	}
	return run, step, nil
}

// LockPipelineStepsByJobRunIDs is LockPipelineStepByJobRunID for many job runs:
// it locks, in id order, the runs of the steps those job runs execute, and then
// reads the steps, in one round trip. A job run that executes no step is left
// out of the result.
//
//nolint:maintidx // Lock the runs in id order, then read the steps.
func (q *Queries) LockPipelineStepsByJobRunIDs(ctx context.Context, jobRunIDs []string) ([]domain.PipelineRun, []domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineStepsByJobRunIDs")
	defer span.End()

	lockRuns := `SELECT ` + lockedPipelineRunColumns + `
		FROM pipeline_runs
		WHERE id IN (SELECT pipeline_run_id FROM pipeline_step_runs WHERE job_run_id = ANY($1::uuid[]))
		ORDER BY id
		FOR NO KEY UPDATE`
	readSteps := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE job_run_id = ANY($1::uuid[])`

	var runRows, stepRows func() (pgx.Rows, error)
	if sender, ok := q.db.(interface {
		SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	}); ok {
		batch := &pgx.Batch{}
		batch.Queue(lockRuns, jobRunIDs)
		batch.Queue(readSteps, jobRunIDs)
		results := sender.SendBatch(ctx, batch)
		defer func() { _ = results.Close() }()
		runRows, stepRows = results.Query, results.Query
	} else {
		runRows = func() (pgx.Rows, error) { return q.db.Query(ctx, lockRuns, jobRunIDs) }
		stepRows = func() (pgx.Rows, error) { return q.db.Query(ctx, readSteps, jobRunIDs) }
	}

	rows, err := runRows()
	if err != nil {
		return nil, nil, fmt.Errorf("lock pipeline runs of steps: %w", err)
	}
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.PipelineRun, error) {
		run, err := scanPipelineRun(row)
		if err != nil {
			return domain.PipelineRun{}, err
		}
		return *run, nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("lock pipeline runs of steps: %w", err)
	}
	rows, err = stepRows()
	if err != nil {
		return nil, nil, fmt.Errorf("get locked step runs: %w", err)
	}
	steps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.PipelineStepRun, error) {
		step, err := scanPipelineStepRun(row)
		if err != nil {
			return domain.PipelineStepRun{}, err
		}
		return *step, nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("get locked step runs: %w", err)
	}
	return runs, steps, nil
}

// StepResolution is one step to record as finished and count toward its
// dependents.
type StepResolution struct {
	PipelineRunID string
	StepRunID     string
	StepRef       string
	// From is the status the step is expected to hold and Status the final one
	// it takes. They are equal for a step that is already final.
	From, Status domain.StepRunStatus
	// Output, Error and FinishedAt are written when set and kept otherwise.
	Output     json.RawMessage
	Error      string
	FinishedAt *time.Time
	// Dependents are the step refs that count this step.
	Dependents []string
}

// StepAdvance is what a run looks like once its steps were resolved.
type StepAdvance struct {
	// Resolved are the step runs this call counted. A step that is missing was
	// counted before or no longer holds the expected status.
	Resolved []string
	// Ready are the dependents whose count this call completed.
	Ready []domain.PipelineStepRun
	// Held are steps that were already ready and have not started.
	Held []domain.PipelineStepRun
	// Running are the step refs that are running.
	Running []string
	// Open reports that a step is still pending, waiting or running.
	Open bool
}

// ResolveStepRuns records the steps as finished, counts each toward its
// dependents exactly once, and returns what each run can do next. It is one
// statement for any number of steps. The caller holds the runs' locks.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One statement resolves a whole batch; its parameters and rows stay with it.
func (q *Queries) ResolveStepRuns(ctx context.Context, steps []StepResolution) (map[string]*StepAdvance, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResolveStepRuns")
	defer span.End()

	runIDs := make([]string, len(steps))
	ids := make([]string, len(steps))
	from := make([]string, len(steps))
	to := make([]string, len(steps))
	outputs := make([]*string, len(steps))
	errs := make([]*string, len(steps))
	finished := make([]*time.Time, len(steps))
	var parents, refs []string
	for i := range steps {
		step := &steps[i]
		runIDs[i], ids[i] = step.PipelineRunID, step.StepRunID
		from[i], to[i] = string(step.From), string(step.Status)
		if len(step.Output) > 0 {
			output := string(step.Output)
			outputs[i] = &output
		}
		if step.Error != "" {
			errs[i] = &step.Error
		}
		finished[i] = step.FinishedAt
		for _, ref := range step.Dependents {
			parents = append(parents, step.StepRunID)
			refs = append(refs, ref)
		}
	}

	// The reads after the two updates see the rows as they were before this
	// statement, so a step counted here is in the ready rows and not the held ones.
	//nolint:dupword // the SQL selects one column into two output positions
	rows, err := q.db.Query(ctx, `
		WITH input AS (
			SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::timestamptz[])
				AS i(run_id, id, from_status, to_status, output, error, finished_at)
		),
		runs AS (SELECT DISTINCT run_id FROM input),
		done AS (
			UPDATE pipeline_step_runs s
			SET status = i.to_status,
			    output = COALESCE(i.output::jsonb, s.output),
			    error = COALESCE(i.error, s.error),
			    finished_at = COALESCE(i.finished_at, s.finished_at),
			    advanced = true
			FROM input i
			WHERE s.id = i.id AND s.pipeline_run_id = i.run_id AND s.status = i.from_status AND NOT s.advanced
			RETURNING s.pipeline_run_id AS run_id, s.id
		),
		cleared AS (
			DELETE FROM timers t USING done d
			WHERE t.kind = 'step_advance' AND t.subject_id = d.id::text
		),
		counts AS (
			SELECT d.run_id, e.ref, count(*)::integer AS n
			FROM unnest($8::uuid[], $9::text[]) AS e(parent_id, ref)
			JOIN done d ON d.id = e.parent_id
			GROUP BY d.run_id, e.ref
		),
		counted AS (
			UPDATE pipeline_step_runs c
			SET deps_completed = LEAST(c.deps_required, c.deps_completed + counts.n)
			FROM counts
			WHERE c.pipeline_run_id = counts.run_id AND c.step_ref = counts.ref
			  AND c.status = 'waiting' AND c.started_at IS NULL
			  AND c.id NOT IN (SELECT id FROM input)
			RETURNING c.pipeline_run_id AS run_id, c.id, c.step_ref, c.status, c.deps_completed, c.deps_required, c.created_at
		)
		SELECT 'done', run_id, id, '', '', 0, 0, now() FROM done
		UNION ALL
		SELECT 'ready', run_id, id, step_ref, status, deps_completed, deps_required, created_at
		FROM counted WHERE deps_completed >= deps_required
		UNION ALL
		SELECT 'held', r.run_id, h.id, h.step_ref, h.status, h.deps_completed, h.deps_required, h.created_at
		FROM runs r CROSS JOIN LATERAL (
			SELECT id, step_ref, status, deps_completed, deps_required, created_at
			FROM pipeline_step_runs
			WHERE pipeline_run_id = r.run_id AND status IN ('pending', 'waiting')
			  AND deps_completed >= deps_required AND started_at IS NULL
			  AND id NOT IN (SELECT id FROM input)
			ORDER BY created_at, step_ref
			LIMIT $10
		) h
		UNION ALL
		SELECT 'running', s.pipeline_run_id, s.id, s.step_ref, s.status, 0, 0, s.created_at
		FROM runs r JOIN pipeline_step_runs s ON s.pipeline_run_id = r.run_id AND s.status = 'running'
		WHERE s.id NOT IN (SELECT id FROM done)
		UNION ALL
		SELECT 'open', r.run_id, r.run_id, '', '', 0, 0, now()
		FROM runs r
		WHERE EXISTS (
			SELECT 1 FROM pipeline_step_runs s
			WHERE s.pipeline_run_id = r.run_id AND s.status IN ('pending', 'waiting', 'running')
			  AND s.id NOT IN (SELECT id FROM done)
		)`,
		runIDs, ids, from, to, outputs, errs, finished, parents, refs, readyStepsPerRun)
	if err != nil {
		return nil, fmt.Errorf("resolve step runs: %w", err)
	}
	defer rows.Close()

	advances := make(map[string]*StepAdvance, 1)
	for _, id := range runIDs {
		if advances[id] == nil {
			advances[id] = &StepAdvance{}
		}
	}
	for rows.Next() {
		var kind string
		var step domain.PipelineStepRun
		if err := rows.Scan(&kind, &step.PipelineRunID, &step.ID, &step.StepRef, &step.Status,
			&step.DepsCompleted, &step.DepsRequired, &step.CreatedAt); err != nil {
			return nil, fmt.Errorf("resolve step runs scan: %w", err)
		}
		advance := advances[step.PipelineRunID]
		if advance == nil {
			return nil, fmt.Errorf("resolve step runs: unexpected pipeline run %s", step.PipelineRunID)
		}
		switch kind {
		case "done":
			advance.Resolved = append(advance.Resolved, step.ID)
		case "ready":
			advance.Ready = append(advance.Ready, step)
		case "held":
			advance.Held = append(advance.Held, step)
		case "running":
			advance.Running = append(advance.Running, step.StepRef)
		case "open":
			advance.Open = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("resolve step runs: %w", err)
	}
	return advances, nil
}

// StartStepRuns marks the steps running with the job run that executes each. It
// fails with ErrStepRunStarted when one of them was started or ended already, so
// the caller's transaction rolls the job runs back.
func (q *Queries) StartStepRuns(ctx context.Context, stepRunIDs, jobRunIDs []string, startedAt time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StartStepRuns")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		UPDATE pipeline_step_runs s
		SET status = 'running', started_at = $3, job_run_id = i.job_run_id
		FROM unnest($1::uuid[], $2::uuid[]) AS i(id, job_run_id)
		WHERE s.id = i.id AND s.status IN ('pending', 'waiting') AND s.started_at IS NULL`,
		stepRunIDs, jobRunIDs, startedAt)
	if err != nil {
		return fmt.Errorf("start step runs: %w", err)
	}
	if tag.RowsAffected() != int64(len(stepRunIDs)) {
		return fmt.Errorf("start step runs: %w", ErrStepRunStarted)
	}
	return nil
}

// StepStartWrite marks the step a job run executes as running in the statement
// that creates the run, so a single start costs one round trip and the step never
// reads running without its run. Started reports whether the step was marked: it
// is false when the step had started or ended already, and the caller then rolls
// the transaction back, as StartStepRuns does.
type StepStartWrite struct {
	StepRunID string
	StartedAt time.Time

	started bool
}

// RunWrite implements RunWrite.
func (w *StepStartWrite) RunWrite(bind func(any) string) (expressions, written string) {
	return `step_started AS (
	UPDATE pipeline_step_runs s SET status = 'running', started_at = ` + bind(w.StartedAt) + `::timestamptz, job_run_id = m.id
	FROM moved m
	WHERE s.id = ` + bind(w.StepRunID) + `::uuid AND s.status IN ('pending', 'waiting') AND s.started_at IS NULL
	RETURNING 1
)`, "step_started"
}

// Written implements RunWrite.
func (w *StepStartWrite) Written(rows int64) { w.started = rows == 1 }

// Started reports whether the statement marked the step running.
func (w *StepStartWrite) Started() bool { return w.started }

// ListUncountedStepRuns returns the final steps of a run that have not been
// counted toward their dependents.
func (q *Queries) ListUncountedStepRuns(ctx context.Context, pipelineRunID string) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListUncountedStepRuns")
	defer span.End()

	return q.listUncountedStepRuns(ctx, pipelineRunID, "")
}

// ListUncountedStepRunsScoped is ListUncountedStepRuns for a pipeline run of the project.
func (q *Queries) ListUncountedStepRunsScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListUncountedStepRunsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list uncounted step runs: %w", err)
	}
	return q.listUncountedStepRuns(ctx, pipelineRunID, projectID)
}

// listUncountedStepRuns lists the ended steps not yet counted. A projectID holds the pipeline run to
// that project.
func (q *Queries) listUncountedStepRuns(ctx context.Context, pipelineRunID, projectID string) ([]domain.PipelineStepRun, error) {
	args := sqlArgs{pipelineRunID}
	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1 AND NOT advanced
		  AND status IN ('completed', 'failed', 'skipped', 'canceled')`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	query += `
		ORDER BY created_at, step_ref`
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list uncounted step runs: %w", err)
	}
	defer rows.Close()

	var steps []domain.PipelineStepRun
	for rows.Next() {
		step, err := scanPipelineStepRun(rows)
		if err != nil {
			return nil, fmt.Errorf("list uncounted step runs scan: %w", err)
		}
		steps = append(steps, *step)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list uncounted step runs: %w", err)
	}
	return steps, nil
}
