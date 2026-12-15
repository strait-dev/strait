package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// Code that changes under a workflow run (specs/workflowversion): the end of a call that the endpoint answered
// with version_gone, the count of the journal that the end of a completed call compares with what the code met,
// and the release of runs that the hold policy paused.

// TopicWorkflowRunVersionHeld is the event a run writes when the hold policy pauses it, in the transaction of the
// pause, so the alert goes out once and only for a run that is held.
const TopicWorkflowRunVersionHeld = "workflow_run.version_held"

// WorkflowVersionGone is the part of a move that ends a call answered with version_gone. The run stays pinned
// unless the named version is registered for its workflow and the policy is not hold: then it is pinned to that
// version and called again at once. Otherwise it is called again at DueAt of the number of version_gone answers
// in a row, this one included. With Hold the move pauses the run and writes the alert.
type WorkflowVersionGone struct {
	// CodeVersion is the version the endpoint said it runs.
	CodeVersion string
	Hold        bool
	DueAt       func(gone int) time.Time
}

// workflowVersionGoneSQL writes the end of a call answered with version_gone, under the lock the end of the call
// took on the run: it pins the run to the named version when that version is another one of its workflow and the
// policy lets the run move, counts the answer on the attempt, and writes the alert of a hold. One statement, so a
// call that is answered so costs one round trip more than another end.
const workflowVersionGoneSQL = `
WITH named AS (
	SELECT v.id FROM runs r
	JOIN workflow_versions v ON v.workflow_id = r.definition_id AND v.project_id = r.project_id
	WHERE r.id = $1::uuid AND r.kind = 'workflow' AND NOT $4::bool
	  AND v.code_version = $3::text AND v.id IS DISTINCT FROM r.version_id
),
pinned AS (
	UPDATE runs r SET version_id = n.id FROM named n
	WHERE r.id = $1::uuid AND r.kind = 'workflow'
	RETURNING r.id
),
counted AS (
	UPDATE run_attempts a SET
		versions_gone = CASE WHEN EXISTS (SELECT 1 FROM named) THEN 0 ELSE a.versions_gone + 1 END,
		version_held = $4::bool
	WHERE a.run_id = $1::uuid AND a.attempt_number = $2::int
	RETURNING a.versions_gone
),
alert AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
	SELECT r.project_id, r.environment_id, '` + TopicWorkflowRunVersionHeld + `', 'run', r.id::text,
		jsonb_build_object('run_id', r.id, 'workflow_id', r.definition_id, 'project_id', r.project_id,
			'version_id', r.version_id, 'code_version', $3::text)
	FROM runs r
	WHERE $4::bool AND r.id = $1::uuid AND r.kind = 'workflow'
)
SELECT EXISTS (SELECT 1 FROM pinned), COALESCE((SELECT versions_gone FROM counted), 1)`

// applyWorkflowVersionGone writes the version_gone part of move before the move itself, in the transaction that
// ends the call, and sets when the run is due. A move without that part writes nothing.
func (q *Queries) applyWorkflowVersionGone(ctx context.Context, end WorkflowCallEnd, move *WorkflowCallMove) error {
	gone := move.VersionGone
	if gone == nil {
		return nil
	}
	var (
		pinned bool
		count  int32
	)
	if err := q.db.QueryRow(ctx, workflowVersionGoneSQL, end.RunID, end.Attempt, gone.CodeVersion, gone.Hold).Scan(&pinned, &count); err != nil {
		return fmt.Errorf("version gone: %w", err)
	}
	switch {
	case gone.Hold:
		move.DueAt = nil
	case pinned:
		// The named version answers: call it at once, and the check of the journal protects the run.
		move.DueAt = nil
	case gone.DueAt != nil:
		move.DueAt = new(gone.DueAt(int(count)))
	}
	return nil
}

// workflowJournalCountSQL counts the rows of a run's journal by its primary key.
const workflowJournalCountSQL = `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1::uuid`

// countWorkflowJournal returns how many rows the journal of a run holds. The end of a call reads it after it
// locked the run, so no save of the call can still add one.
func (q *Queries) countWorkflowJournal(ctx context.Context, runID string) (int, error) {
	var rows int64
	if err := q.db.QueryRow(ctx, workflowJournalCountSQL, runID).Scan(&rows); err != nil {
		return 0, fmt.Errorf("count the journal: %w", err)
	}
	return int(rows), nil
}

// maxReleasedRuns is the most held runs one release moves. A registration releases the rest with its next call.
const maxReleasedRuns = 500

// workflowHeldRunsSQL locks, in id order, the runs of a version that the hold policy paused, and whose pause is
// still that one.
//
// state-ok: idx_runs_definition_created finds the runs of the workflow, and a release is rare.
const workflowHeldRunsSQL = `
SELECT r.id::text, r.attempt FROM runs r
JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
WHERE r.definition_id = (SELECT v.workflow_id FROM workflow_versions v WHERE v.id = $2::uuid)
  AND r.project_id = $1::uuid AND r.version_id = $2::uuid AND r.kind = 'workflow' AND r.state = 'paused'
  AND a.version_held
ORDER BY r.id
LIMIT $3
FOR NO KEY UPDATE OF r`

// workflowReleaseAttemptSQL clears the marks of version_gone on the attempt of a released run.
const workflowReleaseAttemptSQL = `
UPDATE run_attempts SET version_held = false, versions_gone = 0
WHERE run_id = $1::uuid AND attempt_number = $2::int AND version_held`

// SetWorkflowQueuedAnnouncer sets how a release of held runs sends their ready events, in its transaction. The
// queue of the same data path gives it at startup; without one the reconciler of the queue sends them late.
func (q *Queries) SetWorkflowQueuedAnnouncer(announce WorkflowQueuedAnnouncer) {
	q.workflowQueued = announce
}

// releasedWorkflowRunSQL reads a workflow run its transaction moved to queued, as its ready event needs it.
var releasedWorkflowRunSQL = "SELECT " + RunColumns("r", "NULL::timestamptz") + ", r.ready_generation FROM runs r" +
	" WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow' AND r.state = 'queued'"

// AnnounceQueuedWorkflowRun sends, in q's transaction, the ready event of a workflow run the transaction moved to
// queued, such as one a cost budget released, so it never waits for the reconciler. Without an announcer it sends
// nothing. A route not set up is an error with UnpreparedRouteKeys: the caller's transaction runs in
// RunInTxAnnouncingWorkflows, which sets the route up and runs it again.
func (q *Queries) AnnounceQueuedWorkflowRun(ctx context.Context, scope ProjectScope, runID string) error {
	if q.workflowQueued == nil {
		return nil
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("announce queued workflow run: %w", err)
	}
	runs, err := queryReleasedRuns(ctx, q.db, releasedWorkflowRunSQL, runID, projectID)
	if err != nil {
		return fmt.Errorf("announce queued workflow run: %w", err)
	}
	if len(runs) == 0 {
		return nil
	}
	return q.workflowQueued.AnnounceQueuedInTx(ctx, q.db, runs)
}

// RunInTxAnnouncingWorkflows is RunInTx for a transaction that may announce queued workflow runs: when the announcer
// finds a queue route not set up, the transaction rolls back, the route is set up with no transaction held, and fn
// runs again from the start.
func (q *Queries) RunInTxAnnouncingWorkflows(ctx context.Context, fn func(context.Context, *Queries) error) error {
	return q.runInTxAnnouncing(ctx, q.workflowQueued, fn)
}

// ReleaseHeldWorkflowRuns queues the runs of a code version that the hold policy paused, at most 500, because a
// registration brought the version back, and sends their ready events in the same transaction, so no released run
// waits for the reconciler. It returns how many it queued. A run that a person paused afterwards is no longer held,
// so it stays paused.
func (q *Queries) ReleaseHeldWorkflowRuns(ctx context.Context, scope ProjectScope, versionID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReleaseHeldWorkflowRuns")
	defer span.End()

	bound, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("release held workflow runs: %w", err)
	}
	released := 0
	err = bound.runInTxAnnouncing(ctx, q.workflowQueued, func(ctx context.Context, tx *Queries) error {
		released = 0
		held, err := tx.lockHeldWorkflowRuns(ctx, scope, versionID)
		if err != nil {
			return err
		}
		var queued []*domain.JobRun
		for _, run := range held {
			if _, err := tx.db.Exec(ctx, workflowReleaseAttemptSQL, run.id, run.attempt); err != nil {
				return err
			}
			runs, err := queryReleasedRuns(ctx, tx.db, workflowResumeQueuedSQL, run.id)
			if err != nil {
				return err
			}
			queued = append(queued, runs...)
		}
		released = len(queued)
		if q.workflowQueued == nil || len(queued) == 0 {
			return nil
		}
		return q.workflowQueued.AnnounceQueuedInTx(ctx, tx.db, queued)
	})
	if err != nil {
		return 0, fmt.Errorf("release held workflow runs: %w", err)
	}
	return released, nil
}

type heldWorkflowRun struct {
	id      string
	attempt int
}

func (q *Queries) lockHeldWorkflowRuns(ctx context.Context, scope ProjectScope, versionID string) ([]heldWorkflowRun, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, workflowHeldRunsSQL, projectID, versionID, maxReleasedRuns)
	if err != nil {
		return nil, err
	}
	held, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (heldWorkflowRun, error) {
		var (
			run     heldWorkflowRun
			attempt int32
		)
		err := row.Scan(&run.id, &attempt)
		run.attempt = int(attempt)
		return run, err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return held, err
}
