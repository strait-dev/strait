package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
)

// CanceledDescendants is what the cancel of the runs below some runs ended.
type CanceledDescendants struct {
	Count int64
	// JobIDs are the jobs of those runs, each once: runs may wait for an end of them.
	JobIDs []string
}

// CancelDescendantsOfRuns cancels every unfinished run below parentIDs: their children, theirs, and so on, including
// those under a child that already finished. A child can belong to another project than its parent, so the walk follows
// the parent link alone. Runs may wait for an end of the jobs it returns, so the caller releases those once its
// transaction has committed.
func (q *Queries) CancelDescendantsOfRuns(ctx context.Context, parentIDs []string, finishedAt time.Time, reason string) (CanceledDescendants, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelDescendantsOfRuns")
	defer span.End()

	return q.cancelDescendantsOf(ctx, parentIDs, finishedAt, reason, "")
}

// CancelDescendantsOfRunsScoped is CancelDescendantsOfRuns within the project of the scope, whatever
// the environment of a run is. A run of another project is left as it is, with the runs below it.
func (q *Queries) CancelDescendantsOfRunsScoped(ctx context.Context, scope TenantScope, parentIDs []string, finishedAt time.Time, reason string) (CanceledDescendants, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelDescendantsOfRunsScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return CanceledDescendants{}, fmt.Errorf("cancel run descendants: %w", err)
	}
	return q.cancelDescendantsOf(ctx, parentIDs, finishedAt, reason, projectID)
}

// runTreeSQL selects the ids of the runs c that seed picks and of every run below them that within
// allows. The walk goes on below a run that has finished. It does not enter a pipeline run, which its
// own writer cancels. A run is taken once, so the walk ends whatever the parent links say.
func runTreeSQL(seed, within string) string {
	return `WITH RECURSIVE tree AS (
				SELECT c.id FROM runs c WHERE ` + seed + ` AND c.kind <> 'pipeline'` + within + `
				UNION
				SELECT c.id FROM runs c JOIN tree t ON c.parent_run_id = t.id WHERE c.kind <> 'pipeline'` + within + `
			)
			SELECT id FROM tree`
}

// cancelDescendantsOf cancels the unfinished runs below parentIDs, those of one project when
// projectID names it. A run the statement waits for may start a child, or start one and finish, after
// the statement read the tree, so it runs until it reads no unfinished run (specs/cancel-tree). It ends:
// a canceled run starts no child, so each pass finds only runs further down.
func (q *Queries) cancelDescendantsOf(ctx context.Context, parentIDs []string, finishedAt time.Time, reason, projectID string) (CanceledDescendants, error) {
	var canceled CanceledDescendants
	if len(parentIDs) == 0 {
		return canceled, nil
	}
	within, live := "", ""
	args := []any{finishedAt, reason, parentIDs}
	if projectID != "" {
		within, live = ` AND c.project_id = $4::uuid`, ` AND `+liveProject("$4")
		args = append(args, projectID)
	}
	query := moveRunsSQL(q.jobWebhookAttempts(),
		// run-kinds: job, workflow, agent, external. The walk leaves out a pipeline run.
		`SELECT id FROM runs WHERE id IN (
			`+runTreeSQL(`c.parent_run_id = ANY($3::uuid[])`, within)+`
		) AND state IN `+runUnfinishedStates+live+` ORDER BY id FOR UPDATE`,
		runCancelSet,
		`SELECT (SELECT count(*) FROM end_picked), (SELECT count(*) FROM moved),
			ARRAY(SELECT DISTINCT definition_id::text FROM moved WHERE definition_id IS NOT NULL)`,
	)
	for {
		var unfinished, moved int64
		var jobIDs []string
		if err := q.db.QueryRow(ctx, query, args...).Scan(&unfinished, &moved, &jobIDs); err != nil {
			return CanceledDescendants{}, fmt.Errorf("cancel run descendants: %w", err)
		}
		canceled.Count += moved
		canceled.JobIDs = lo.Union(canceled.JobIDs, jobIDs)
		if unfinished == 0 {
			return canceled, nil
		}
	}
}

// LockRunTreesScoped locks, until the transaction of ctx ends, the unfinished runs among ids and
// those of the project below them, in the order every set move takes its locks: the counters of the
// parents that await one of them, the runs and those parents by id, then the open attempts. A
// transaction that cancels the runs and then the runs below them calls it first. Without it the
// second statement would wait for a counter that the end of a child holds while that end waits for
// the parent the first statement moved (specs/lockorder, CancelLocksTreeFirst).
func (q *Queries) LockRunTreesScoped(ctx context.Context, scope TenantScope, ids []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockRunTreesScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock run trees: %w", err)
	}
	return q.lockRunTrees(ctx, runTreeSQL(`c.id = ANY($1::uuid[])`, ` AND c.project_id = $2::uuid`), ids, projectID)
}

// cancelTreeSQL selects the runs $1 of the project $2 and the runs a cancel of them reaches: every run below a workflow
// run, in whatever project, as CancelWorkflowRun does, and the runs of the project below any other.
const cancelTreeSQL = `WITH RECURSIVE tree AS (
				SELECT c.id, c.kind = 'workflow' AS everywhere FROM runs c
				WHERE c.id = ANY($1::uuid[]) AND c.project_id = $2::uuid AND c.kind <> 'pipeline'
				UNION
				SELECT c.id, t.everywhere FROM runs c JOIN tree t ON c.parent_run_id = t.id
				WHERE c.kind <> 'pipeline' AND (t.everywhere OR c.project_id = $2::uuid)
			)
			SELECT id FROM tree`

// LockRunTreesToCancel is LockRunTreesScoped for a set of job runs and workflow runs of the project that one
// transaction cancels: below a workflow run it locks the runs of every project.
func (q *Queries) LockRunTreesToCancel(ctx context.Context, project ProjectScope, ids []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockRunTreesToCancel")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, project)
	if err != nil {
		return fmt.Errorf("lock run trees to cancel: %w", err)
	}
	return q.lockRunTrees(ctx, cancelTreeSQL, ids, projectID)
}

// lockRunTrees locks the unfinished runs that tree selects from the ids $1 and the project $2.
func (q *Queries) lockRunTrees(ctx context.Context, tree string, ids []string, projectID string) error {
	// run-kinds: job, workflow, agent, external. The walk leaves out a pipeline run.
	query := `WITH ` + runChildEndCounters(`SELECT p.id FROM runs p WHERE p.id IN (
			`+tree+`
		) AND p.state IN `+runUnfinishedStates) + `,
locked AS (
	SELECT r.id FROM runs r
	WHERE ` + runChildEndCounterGate + `
	  AND r.id IN (SELECT id FROM end_picked UNION SELECT id FROM awaited) AND r.kind <> 'pipeline'
	ORDER BY r.id
	FOR UPDATE
),
attempts AS (
	SELECT a.run_id FROM run_attempts a
	WHERE a.run_id IN (SELECT id FROM locked) AND a.outcome IS NULL
	ORDER BY a.run_id
	FOR NO KEY UPDATE
)
SELECT (SELECT count(*) FROM locked) + (SELECT count(*) FROM attempts)`
	var locks int64
	if err := q.db.QueryRow(ctx, query, ids, projectID).Scan(&locks); err != nil {
		return fmt.Errorf("lock run trees: %w", err)
	}
	return nil
}

// RecordLateRunResult keeps what a call answered after its run was canceled or timed out. The run
// does not change. It reports false when the run ended another way or already holds one.
func (q *Queries) RecordLateRunResult(ctx context.Context, scope ProjectScope, runID string, attempt int, late json.RawMessage) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordLateRunResult")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("record late run result: %w", err)
	}

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	const query = `
WITH kept AS (
	UPDATE run_attempts a SET late_result = $4::jsonb
	FROM runs r
	WHERE r.id = a.run_id AND r.id = $1::uuid AND r.project_id = $2::uuid
	  AND r.state IN ('canceled', 'timed_out')
	  AND a.attempt_number = $3 AND a.late_result IS NULL
	RETURNING a.run_id, a.attempt_number
),
noted AS (
	INSERT INTO run_events (run_id, type, level, message, data)
	SELECT run_id, 'late_result', 'warn', 'a result arrived after the run ended and was ignored',
	       jsonb_build_object('attempt', attempt_number)
	FROM kept
)
SELECT count(*) FROM kept`

	var kept int
	if err := q.db.QueryRow(ctx, query, runID, scope.ProjectID(), attempt, dbscan.NilIfEmptyRawMessage(late)).Scan(&kept); err != nil {
		return false, fmt.Errorf("record late run result: %w", err)
	}
	return kept > 0, nil
}
