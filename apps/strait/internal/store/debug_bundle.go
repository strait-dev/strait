package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// debugEndEvents is room for the events a full timeline still keeps after its cap: the one that says it is
// full, and the move that ended the run, once more for each replay of a dead letter.
const debugEndEvents = 100

// DebugPart is one list of a debug bundle in time order, read as it is walked.
type DebugPart[T any] struct {
	// Stored is how many rows the run has, which can be more than Rows gives.
	Stored int
	// Dropped is how many rows were never stored.
	Dropped int
	// Rows walks at most as many rows as a bundle takes. It can be walked once, before the next part, and
	// stops at the first error.
	Rows iter.Seq2[T, error]
}

// DebugBundleParts is what is stored of one run at one moment. Only the rows being walked are in memory.
type DebugBundleParts struct {
	// Head is the bundle with its lists empty.
	Head domain.DebugBundle
	// Redaction is what hides the secrets of the run's project, as of the same moment.
	Redaction ProjectRedaction

	Attempts          DebugPart[domain.RunAttempt]
	Steps             DebugPart[domain.WorkflowJournalStep]
	StepRuns          DebugPart[domain.PipelineStepRun]
	StepDecisions     DebugPart[domain.PipelineStepDecision]
	Events            DebugPart[domain.RunEvent]
	Outputs           DebugPart[domain.RunOutput]
	Checkpoints       DebugPart[domain.RunCheckpoint]
	ResourceSnapshots DebugPart[domain.RunResourceSnapshot]
}

// ReadDebugBundle calls read with the parts of a run of any kind, all of one read-only snapshot that ends
// when read returns. A hidden dead letter, a run outside the scope and one that does not exist are the same
// ErrRunNotFound. The parts hold secrets: read passes each one through debug.Redact.
//
// A scope held to an environment reads the job and workflow runs of that environment. Of a pipeline run,
// which can have none, the caller checks the environment itself; the step runs of others are left out.
func (q *Queries) ReadDebugBundle(ctx context.Context, scope TenantScope, runID string, read func(*DebugBundleParts) error) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadDebugBundle")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return fmt.Errorf("read debug bundle: %w", err)
	}
	snapshot := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	return q.withTxOptions(ProjectScopedContext(ctx, projectID), snapshot, func(tx *Queries) error {
		ctx := ProjectScopedContext(ctx, projectID)
		b := debugBundleRead{q: tx, runID: runID, environmentID: environmentID}
		parts, err := b.open(ctx, scope, projectID)
		if err != nil {
			return fmt.Errorf("read debug bundle: %w", err)
		}
		return read(parts)
	})
}

type debugBundleRead struct {
	q                    *Queries
	runID, environmentID string
}

// The counts of the parts that every kind of run can have are read with the run, so that a bundle says what
// it leaves out.
const debugBundleHeadSQL = `
	SELECT r.kind, now(),
	       CASE WHEN r.finished_at < r.debug_since OR EXISTS (
	           SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.started_at < r.debug_since
	       ) THEN r.debug_since END,
	       (SELECT count(*) FROM run_attempts a WHERE a.run_id = r.id),
	       (SELECT count(*) FROM run_events e WHERE e.run_id = r.id),
	       COALESCE((SELECT c.dropped FROM run_timeline_counts c WHERE c.run_id = r.id), 0),
	       (SELECT count(*) FROM run_checkpoints c WHERE c.run_id = r.id),
	       (SELECT count(*) FROM run_outputs o WHERE o.run_id = r.id),
	       (SELECT count(*) FROM run_resource_snapshots s WHERE s.run_id = r.id)
	FROM runs r
	WHERE r.id = $1 AND r.project_id = $2
	  AND ($3::text = '' OR r.kind = 'pipeline' OR r.environment_id = NULLIF($3::text, '')::uuid)
	  AND ` + visibleRun + ` AND `

func (b debugBundleRead) open(ctx context.Context, scope TenantScope, projectID string) (*DebugBundleParts, error) {
	var (
		parts DebugBundleParts
		late  *time.Time
		head  = &parts.Head
	)
	err := b.q.db.QueryRow(ctx, debugBundleHeadSQL+liveProject("$2"), b.runID, projectID, b.environmentID).Scan(
		&head.Kind, &head.ReadAt, &late, &parts.Attempts.Stored, &parts.Events.Stored, &parts.Events.Dropped,
		&parts.Checkpoints.Stored, &parts.Outputs.Stored, &parts.ResourceSnapshots.Stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	if late != nil {
		head.Notes = []domain.DebugNote{{
			Code:    domain.DebugNoteCaptureStartedLate,
			Message: "Debug mode was turned on after the run had started. Resource samples the run sent while it was off were not stored.",
			At:      late,
		}}
	}

	project, err := NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	if head.Kind == domain.RunKindPipeline {
		if head.PipelineRun, err = b.q.GetPipelineRunScoped(ctx, project, b.runID); err != nil {
			return nil, err
		}
		head.InProgress = !head.PipelineRun.Status.IsTerminal()
	} else {
		if head.Run, err = b.q.GetRunScoped(ctx, scope, b.runID); err != nil {
			return nil, err
		}
		head.InProgress = !head.Run.Status.IsTerminal()
	}
	if err := b.countSteps(ctx, &parts); err != nil {
		return nil, err
	}
	if parts.Redaction, err = b.q.GetProjectRedaction(ctx, project); err != nil {
		return nil, err
	}
	b.walk(ctx, &parts)
	return &parts, nil
}

func (b debugBundleRead) countSteps(ctx context.Context, parts *DebugBundleParts) error {
	var err error
	switch parts.Head.Kind {
	case domain.RunKindWorkflow:
		err = b.q.db.QueryRow(ctx, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, b.runID).Scan(&parts.Steps.Stored)
	case domain.RunKindPipeline:
		args := sqlArgs{b.runID}
		inScope := b.stepRunsInScope(&args)
		err = b.q.db.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM pipeline_step_runs WHERE pipeline_run_id = $1`+inScope+`),
			       (SELECT count(*) FROM pipeline_step_decisions d WHERE d.pipeline_run_id = $1`+decisionsOf(inScope)+`)`, args...).
			Scan(&parts.StepRuns.Stored, &parts.StepDecisions.Stored)
	default:
		// The other kinds have no steps.
	}
	return err
}

// stepRunsInScope holds a query over pipeline_step_runs to the environment of the scope.
func (b debugBundleRead) stepRunsInScope(args *sqlArgs) string {
	if b.environmentID == "" {
		return ""
	}
	return stepRunInEnvironment(args.add(b.environmentID))
}

// decisionsOf holds a query over decisions d to those about the step runs that inScope selects.
func decisionsOf(inScope string) string {
	if inScope == "" {
		return ""
	}
	return ` AND EXISTS (SELECT 1 FROM pipeline_step_runs WHERE pipeline_step_runs.id = d.step_run_id` + inScope + `)`
}

// walk sets the rows of each part. The newest rows are picked by id first, so Postgres sorts ids and not
// values to find them.
func (b debugBundleRead) walk(ctx context.Context, parts *DebugBundleParts) {
	parts.Attempts.Rows = debugRows(ctx, b.q, "attempts", scanDebugAttempt, `
		SELECT attempt_number, COALESCE(outcome, ''), COALESCE(worker_id, ''), COALESCE(http_status, 0),
		       COALESCE(error, ''), duration_ms, late_result, started_at, finished_at
		FROM run_attempts
		WHERE id IN (SELECT id FROM run_attempts WHERE run_id = $1 ORDER BY attempt_number DESC LIMIT $2)
		ORDER BY attempt_number`, b.runID, domain.DebugBundleAttempts)
	parts.Events.Rows = debugRows(ctx, b.q, "events", scanRunEvent,
		selectRunEvents+` ORDER BY created_at, id LIMIT $2`, b.runID, domain.DebugBundleEvents+debugEndEvents)
	parts.Outputs.Rows = debugRows(ctx, b.q, "outputs", scanRunOutput, `
		SELECT id, run_id, output_key, schema, value, created_at
		FROM run_outputs
		WHERE id IN (SELECT id FROM run_outputs WHERE run_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2)
		ORDER BY created_at, id`, b.runID, domain.DebugBundleOutputs)
	// A checkpoint gets its number under a lock, so the number is the order they were made in.
	parts.Checkpoints.Rows = debugRows(ctx, b.q, "checkpoints", scanRunCheckpoint, `
		SELECT id, run_id, sequence, source, state, created_at
		FROM run_checkpoints
		WHERE id IN (SELECT id FROM run_checkpoints WHERE run_id = $1 ORDER BY sequence DESC, id DESC LIMIT $2)
		ORDER BY sequence, id`, b.runID, domain.DebugBundleCheckpoints)
	parts.ResourceSnapshots.Rows = debugRows(ctx, b.q, "resource snapshots", scanRunResourceSnapshot, `
		SELECT id, run_id, cpu_percent, memory_mb, memory_limit_mb, network_rx_bytes, network_tx_bytes, created_at
		FROM run_resource_snapshots
		WHERE id IN (SELECT id FROM run_resource_snapshots WHERE run_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2)
		ORDER BY created_at, id`, b.runID, domain.DebugBundleResourceSnapshots)

	parts.Steps.Rows = emptyRows[domain.WorkflowJournalStep]
	if parts.Head.Kind == domain.RunKindWorkflow {
		parts.Steps.Rows = debugRows(ctx, b.q, "steps", scanJournalStep, `
			SELECT step_key::text, name, counter, branch, kind, state, attempt, COALESCE(decided_by, ''), timed_out,
			       COALESCE(child_run_id::text, ''), result::text, result_ref::text, error::text, started_at, saved_at, next_try_at
			FROM workflow_run_steps
			WHERE run_id = $1 AND step_key IN (
				SELECT step_key FROM workflow_run_steps WHERE run_id = $1
				ORDER BY COALESCE(started_at, saved_at) DESC, step_key DESC LIMIT $2)
			ORDER BY COALESCE(started_at, saved_at), step_key`, b.runID, domain.DebugBundleSteps)
	}
	parts.StepRuns.Rows = emptyRows[domain.PipelineStepRun]
	parts.StepDecisions.Rows = emptyRows[domain.PipelineStepDecision]
	if parts.Head.Kind == domain.RunKindPipeline {
		args := sqlArgs{b.runID, domain.DebugBundleStepRuns}
		inScope := b.stepRunsInScope(&args)
		parts.StepRuns.Rows = debugRows(ctx, b.q, "step runs", scanPipelineStepRun, `
			SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
			       deps_completed, deps_required, CASE WHEN `+stepOfVisibleRun+` THEN output END,
			       CASE WHEN `+stepOfVisibleRun+` THEN output_ref END, CASE WHEN `+stepOfVisibleRun+` THEN error END, started_at, finished_at, attempt, created_at
			FROM pipeline_step_runs
			WHERE id IN (SELECT id FROM pipeline_step_runs WHERE pipeline_run_id = $1`+inScope+`
				ORDER BY created_at DESC, id DESC LIMIT $2)
			ORDER BY created_at, id`, args...)
		args = sqlArgs{b.runID, domain.DebugBundleStepDecisions}
		inScope = b.stepRunsInScope(&args)
		parts.StepDecisions.Rows = debugRows(ctx, b.q, "step decisions", scanStepDecision, `
			SELECT `+stepDecisionColumns+`
			FROM pipeline_step_decisions
			WHERE id IN (SELECT d.id FROM pipeline_step_decisions d WHERE d.pipeline_run_id = $1`+decisionsOf(inScope)+`
				ORDER BY d.created_at DESC, d.id DESC LIMIT $2)
			ORDER BY created_at, id`, args...)
	}
}

func emptyRows[T any](func(T, error) bool) {}

// debugRows walks the rows of a query without holding more than one of them.
func debugRows[T any](ctx context.Context, q *Queries, part string, scan func(scanTarget) (*T, error), sql string, args ...any) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var none T
		rows, err := q.db.Query(ctx, sql, args...)
		if err != nil {
			yield(none, fmt.Errorf("read debug bundle %s: %w", part, err))
			return
		}
		defer rows.Close()
		for rows.Next() {
			row, err := scan(rows)
			if err != nil {
				yield(none, fmt.Errorf("read debug bundle %s: %w", part, err))
				return
			}
			if !yield(*row, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(none, fmt.Errorf("read debug bundle %s: %w", part, err))
		}
	}
}

func scanDebugAttempt(row scanTarget) (*domain.RunAttempt, error) {
	var a domain.RunAttempt
	var late []byte
	if err := row.Scan(&a.Attempt, &a.Outcome, &a.WorkerID, &a.HTTPStatus, &a.Error, &a.DurationMs, &late, &a.StartedAt, &a.FinishedAt); err != nil {
		return nil, err
	}
	a.LateResult = late
	return &a, nil
}

func scanJournalStep(row scanTarget) (*domain.WorkflowJournalStep, error) {
	var s domain.WorkflowJournalStep
	var result, ref, failure *string
	if err := row.Scan(&s.StepKey, &s.Name, &s.Counter, &s.Branch, &s.Kind, &s.State, &s.Attempt, &s.DecidedBy, &s.TimedOut,
		&s.ChildRunID, &result, &ref, &failure, &s.StartedAt, &s.SavedAt, &s.NextTryAt); err != nil {
		return nil, err
	}
	s.Result = rawOf(result)
	if ref != nil {
		if err := json.Unmarshal([]byte(*ref), &s.ResultRef); err != nil {
			return nil, fmt.Errorf("unmarshal result reference: %w", err)
		}
	}
	if failure != nil {
		if err := json.Unmarshal([]byte(*failure), &s.Error); err != nil {
			return nil, fmt.Errorf("unmarshal step error: %w", err)
		}
	}
	return &s, nil
}
