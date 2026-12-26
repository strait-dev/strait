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
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
	SELECT r.project_id, r.environment_id, '` + TopicWorkflowRunVersionHeld + `', 'run', r.id::text,
		r.metadata->>'` + domain.RunMetadataTraceParent + `',
		jsonb_build_object('run_id', r.id, 'workflow_id', r.definition_id, 'project_id', r.project_id,
			'version_id', r.version_id, 'code_version', $3::text)
	FROM runs r
	WHERE $4::bool AND r.id = $1::uuid AND r.kind = 'workflow'
)
SELECT EXISTS (SELECT 1 FROM pinned), COALESCE((SELECT versions_gone FROM counted), 1)`

// workflowVersionGonePolicySQL reads the version-gone policy of a run's workflow with a share lock of the workflow
// row. A registration that changes the policy takes the row FOR NO KEY UPDATE, which the share lock excludes, so
// the end of a call and the change are serialized: an end that commits first is a held run the release of the
// registration finds, and an end that waited reads the new policy. The end holds the lock of the run already; a
// registration locks no run in its transaction and releases held runs only after it committed, so the two never
// wait for each other in a cycle.
const workflowVersionGonePolicySQL = `
SELECT w.version_gone_policy FROM runs r
JOIN workflows w ON w.id = r.definition_id AND w.project_id = r.project_id
WHERE r.id = $1::uuid AND r.kind = 'workflow'
FOR SHARE OF w`

// lockWorkflowVersionGonePolicy returns the version-gone policy of the run's workflow as it stands now, under a
// share lock of the workflow until the end of the transaction.
func (q *Queries) lockWorkflowVersionGonePolicy(ctx context.Context, runID string) (domain.VersionGonePolicy, error) {
	var policy string
	if err := q.db.QueryRow(ctx, workflowVersionGonePolicySQL, runID).Scan(&policy); err != nil {
		return "", fmt.Errorf("read version gone policy: %w", err)
	}
	return domain.VersionGonePolicy(policy), nil
}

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
		move.DueAt, move.DueIn = nil, 0
	case pinned:
		// The named version answers: call it at once, and the check of the journal protects the run.
		move.DueAt, move.DueIn = nil, 0
	case gone.DueAt != nil:
		move.DueAt = new(gone.DueAt(int(count)))
	}
	return nil
}

// releaseBatchSize is the most held runs one transaction of a release moves. A release takes batches until one
// comes back short, so it releases every held run; the size bounds only the locks and the ready events of one
// transaction. A variable, so a test can make it small.
var releaseBatchSize = 500

// workflowHeldRunsSQL locks, in id order, the runs of a version that the hold policy paused, and whose pause is
// still that one. Every registration runs it once for each workflow it names, the unchanged ones too, so it must
// not read the history of a workflow: idx_runs_live finds the paused runs of the workflow by index_state.
const workflowHeldRunsSQL = `
SELECT r.id::text, r.attempt FROM runs r
JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
WHERE r.definition_id = (SELECT v.workflow_id FROM workflow_versions v WHERE v.id = $2::uuid)
  AND r.index_state = 'paused'
  AND r.project_id = $1::uuid AND r.version_id = $2::uuid AND r.kind = 'workflow' AND r.state = 'paused'
  AND a.version_held
ORDER BY r.id
LIMIT $3
FOR NO KEY UPDATE OF r`

// workflowHeldRunsOfWorkflowSQL is workflowHeldRunsSQL for every version of a workflow: under move_on no run of
// the workflow stays held, whatever its version, since the policy that held it no longer applies.
const workflowHeldRunsOfWorkflowSQL = `
SELECT r.id::text, r.attempt FROM runs r
JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
WHERE r.definition_id = $2::uuid
  AND r.index_state = 'paused'
  AND r.project_id = $1::uuid AND r.kind = 'workflow' AND r.state = 'paused'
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

// ReleaseHeldWorkflowRuns queues every run of a code version that the hold policy paused, because a registration
// brought the version back, and sends their ready events in the transaction that queues them, so no released run
// waits for the reconciler. Each batch of releaseBatchSize runs is a transaction of its own, and the release goes
// on until a batch comes back short: a registration may be the last one, and a held run that it leaves waits for
// a person. It returns how many it queued, with an error too, for the batches that committed before the error. A
// run that a person paused afterwards is no longer held, so it stays paused.
func (q *Queries) ReleaseHeldWorkflowRuns(ctx context.Context, scope ProjectScope, versionID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReleaseHeldWorkflowRuns")
	defer span.End()
	released, err := q.releaseHeld(ctx, scope, workflowHeldRunsSQL, versionID)
	if err != nil {
		return released, fmt.Errorf("release held workflow runs: %w", err)
	}
	return released, nil
}

// ReleaseHeldRunsOfWorkflow is ReleaseHeldWorkflowRuns for every version of a workflow whose policy is move_on,
// as a registration that changed the policy from hold leaves it: the runs held before the change are queued, and
// their next call moves them to the version that answers. A registration of a move_on workflow runs it every
// time, so a run that a call held while the change committed, and a release that failed, wait only for the next
// registration.
func (q *Queries) ReleaseHeldRunsOfWorkflow(ctx context.Context, scope ProjectScope, workflowID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReleaseHeldRunsOfWorkflow")
	defer span.End()
	released, err := q.releaseHeld(ctx, scope, workflowHeldRunsOfWorkflowSQL, workflowID)
	if err != nil {
		return released, fmt.Errorf("release held runs of workflow: %w", err)
	}
	return released, nil
}

// releaseHeld takes batches of the held runs that heldSQL finds for target until one comes back short.
func (q *Queries) releaseHeld(ctx context.Context, scope ProjectScope, heldSQL, target string) (int, error) {
	bound, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, err
	}
	released := 0
	for {
		queued, full, err := bound.releaseHeldBatch(ctx, q.workflowQueued, scope, heldSQL, target)
		released += queued
		if err != nil {
			return released, err
		}
		if !full {
			return released, nil
		}
		if err := ctx.Err(); err != nil {
			return released, err
		}
	}
}

// releaseHeldBatch releases at most releaseBatchSize held runs that heldSQL finds for target in one transaction.
// full reports that it locked that many, so more may wait. It clears version_held on every run it locked, also on
// one it could not queue, so no later batch finds the same run and the release ends.
func (q *Queries) releaseHeldBatch(ctx context.Context, announce WorkflowQueuedAnnouncer, scope ProjectScope, heldSQL, target string) (released int, full bool, err error) {
	err = q.runInTxAnnouncing(ctx, announce, func(ctx context.Context, tx *Queries) error {
		released, full = 0, false
		held, err := tx.lockHeldWorkflowRuns(ctx, scope, heldSQL, target)
		if err != nil {
			return err
		}
		full = len(held) >= releaseBatchSize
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
		if announce == nil || len(queued) == 0 {
			return nil
		}
		return announce.AnnounceQueuedInTx(ctx, tx.db, queued)
	})
	if err != nil {
		return 0, false, err
	}
	return released, full, nil
}

type heldWorkflowRun struct {
	id      string
	attempt int
}

func (q *Queries) lockHeldWorkflowRuns(ctx context.Context, scope ProjectScope, heldSQL, target string) ([]heldWorkflowRun, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, heldSQL, projectID, target, releaseBatchSize)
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
