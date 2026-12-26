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

// Pause, resume and cancel of a code-first workflow run (specs/workflowcall, rules 4 and 7; specs/deadline).
//
// A pause of a running run is a request, not a move: the run stays running and its open attempt says a pause was
// asked for. The reply to the next save of the call carries it, the call ends, and the end of the call makes the run
// paused. So the step in flight is saved (P5-D8). A queued or a waiting run has no call and is paused at once; the
// move raises its claim number, which its suspended attempt takes, so a late save is refused.

// ErrWorkflowRunFinal is a pause, resume or cancel of a workflow run that has ended. Nothing changed.
var ErrWorkflowRunFinal = errors.New("the workflow run has ended")

// ErrWorkflowRunNotPaused is a resume of a workflow run that is neither paused nor running with a pause asked for.
var ErrWorkflowRunNotPaused = errors.New("the workflow run is not paused")

// WorkflowRunControl says what a pause, resume or cancel did. From and To are runs.state before and after.
type WorkflowRunControl struct {
	From, To domain.RunStateName
	// PauseRequested says the run is running with a pause asked for: it is paused when its call ends.
	PauseRequested bool
	// Changed is false for a request that found the run as it asked, such as a second pause.
	Changed bool
	// Children is the number of runs below the run that a cancel ended.
	Children int64
}

// WorkflowQueuedAnnouncer sends the ready events of runs that the transaction tx moved to queued, so a resumed run is
// never left queued without one.
type WorkflowQueuedAnnouncer interface {
	// AnnounceQueuedInTx sends the events on tx and takes no other connection: a queue route this process has not
	// set up is an error with UnpreparedRouteKeys, and the transaction then rolls back and starts again once
	// PrepareRoutes, with no transaction held, has set the routes up. A transaction that waited for a second
	// connection while it held one could wait for itself when the pool has no other free.
	AnnounceQueuedInTx(ctx context.Context, tx DBTX, runs []*domain.JobRun) error
	// PrepareRoutes sets up queue routes. It is called holding no transaction.
	PrepareRoutes(ctx context.Context, routeKeys []string) error
}

// WorkflowAnnounceFunc is a WorkflowQueuedAnnouncer that never needs a queue route set up.
type WorkflowAnnounceFunc func(ctx context.Context, tx DBTX, runs []*domain.JobRun) error

// AnnounceQueuedInTx calls f.
func (f WorkflowAnnounceFunc) AnnounceQueuedInTx(ctx context.Context, tx DBTX, runs []*domain.JobRun) error {
	return f(ctx, tx, runs)
}

// PrepareRoutes does nothing: f needs no route set up.
func (WorkflowAnnounceFunc) PrepareRoutes(context.Context, []string) error { return nil }

// unpreparedRoutes is the error of an announcer that needs queue routes this process has not set up.
type unpreparedRoutes interface {
	UnpreparedRouteKeys() []string
}

// maxWorkflowRoutePrepares bounds the passes of a transaction that announces: each pass sets up the routes the one
// before it found missing, and a route stays set up once it is.
const maxWorkflowRoutePrepares = 4

// runInTxAnnouncing runs fn in a transaction of q, whose announce may find a queue route not set up. The transaction
// then rolls back, the routes are set up with no transaction held, and fn runs again from the start. Inside a
// transaction of the caller the error goes back to the caller, which holds that transaction and must roll it back.
func (q *Queries) runInTxAnnouncing(ctx context.Context, announce WorkflowQueuedAnnouncer, fn func(context.Context, *Queries) error) error {
	err := q.RunInTx(ctx, fn)
	if q.joinsOpenTx(ctx) {
		return err
	}
	for range maxWorkflowRoutePrepares {
		var unprepared unpreparedRoutes
		if announce == nil || !errors.As(err, &unprepared) {
			return err
		}
		if err := announce.PrepareRoutes(ctx, unprepared.UnpreparedRouteKeys()); err != nil {
			return fmt.Errorf("prepare queue routes: %w", err)
		}
		err = q.RunInTx(ctx, fn)
	}
	return err
}

// workflowControlLockSQL locks a workflow run of the scope and reads what a pause or a resume decides on. The run is
// locked before its attempt, as every move locks them.
const workflowControlLockSQL = `
SELECT r.state, r.ready_generation, r.attempt, a.attempt_number IS NOT NULL, COALESCE(a.pause_requested, false),
	COALESCE(a.waits_resolved, 0)
FROM runs r
LEFT JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow'
  AND ($3::text = '' OR r.environment_id = NULLIF($3::text, '')::uuid)
FOR NO KEY UPDATE OF r`

// workflowControlRow is a workflow run under the lock of a pause or a resume.
type workflowControlRow struct {
	state          domain.RunStateName
	generation     int64
	attempt        int
	attemptOpen    bool
	pauseRequested bool
	waitsResolved  int
}

func (q *Queries) lockWorkflowControl(ctx context.Context, runID, projectID, environmentID string) (workflowControlRow, error) {
	var (
		row            workflowControlRow
		state          string
		attempt, waits int32
	)
	err := q.db.QueryRow(ctx, workflowControlLockSQL, runID, projectID, environmentID).Scan(&state, &row.generation,
		&attempt, &row.attemptOpen, &row.pauseRequested, &waits)
	if errors.Is(err, pgx.ErrNoRows) {
		return workflowControlRow{}, ErrRunNotFound
	}
	if err != nil {
		return workflowControlRow{}, err
	}
	row.state, row.attempt, row.waitsResolved = domain.RunStateName(state), int(attempt), int(waits)
	return row, nil
}

// workflowPauseFlagSQL asks the call that holds a running run to stop. It writes the open attempt, which the save
// locks too, so a save either sees the request or commits before it.
const workflowPauseFlagSQL = `
UPDATE run_attempts SET pause_requested = $3::boolean
WHERE run_id = $1::uuid AND attempt_number = $2 AND outcome IS NULL`

// workflowPauseMoveSQL pauses a queued or a waiting workflow run. Its claim number goes up, which ends a claim of a
// queued run that has not started yet, and the suspended attempt of a waiting run takes the new number.
var workflowPauseMoveSQL = quietMoveRunsSQL(
	`SELECT id FROM runs WHERE id = $1::uuid AND kind = 'workflow' AND state = $2::text FOR UPDATE`,
	`state = 'paused', ready_generation = r.ready_generation + 1`,
	`SELECT ready_generation FROM moved`,
)

// workflowPauseNoteSQL keeps what a resume of a run paused while it waited needs to know.
const workflowPauseNoteSQL = `
INSERT INTO workflow_run_pauses (run_id, project_id, ready_generation, waits_resolved)
VALUES ($1::uuid, $2::uuid, $3, $4)
ON CONFLICT (run_id) DO UPDATE SET ready_generation = EXCLUDED.ready_generation,
	waits_resolved = EXCLUDED.waits_resolved, paused_at = now()`

// PauseWorkflowRun pauses a workflow run of the scope. A running run gets a pause request and stays running until its
// call ends; a queued or a waiting run is paused at once. A run that a budget holds stays paused, and from then on
// only a resume ends that: its hold is closed. Any other paused run, or a running one that already has a request, is
// left as it is. An ended run is ErrWorkflowRunFinal, and a run outside the scope ErrRunNotFound.
func (q *Queries) PauseWorkflowRun(ctx context.Context, scope TenantScope, runID string) (WorkflowRunControl, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PauseWorkflowRun")
	defer span.End()

	bound, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowRunControl{}, fmt.Errorf("pause workflow run: %w", err)
	}
	var out WorkflowRunControl
	err = bound.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		row, err := tx.lockWorkflowControl(ctx, runID, projectID, environmentID)
		if err != nil {
			return err
		}
		out = WorkflowRunControl{From: row.state, To: row.state, PauseRequested: row.pauseRequested}
		switch {
		case row.state.IsFinal():
			return ErrWorkflowRunFinal
		case row.state == domain.RunStatePaused:
			out.Changed, err = tx.closeCostHoldOfPause(ctx, projectID, runID, row.generation)
			return err
		case row.state == domain.RunStateRunning:
			return tx.flagWorkflowPause(ctx, runID, row, &out)
		case row.state == domain.RunStateQueued || row.state == domain.RunStateWaiting:
			return tx.pauseWorkflowRunNow(ctx, runID, projectID, row, &out)
		default:
			// A scheduled run has not been due yet: pausing it is not a move of a code-first run.
			return ErrWorkflowRunNotPaused
		}
	})
	if err != nil {
		// out names the state of an ended run, so the caller can tell it with ErrWorkflowRunFinal.
		return out, fmt.Errorf("pause workflow run: %w", err)
	}
	return out, nil
}

// flagWorkflowPause asks the open call of a running run to end paused once its step in flight is saved (P5-D8).
// A request already made, or a run between calls, changes nothing.
func (q *Queries) flagWorkflowPause(ctx context.Context, runID string, row workflowControlRow, out *WorkflowRunControl) error {
	if row.pauseRequested || !row.attemptOpen {
		return nil
	}
	if _, err := q.db.Exec(ctx, workflowPauseFlagSQL, runID, row.attempt, true); err != nil {
		return err
	}
	out.PauseRequested, out.Changed = true, true
	return nil
}

func (q *Queries) pauseWorkflowRunNow(ctx context.Context, runID, projectID string, row workflowControlRow, out *WorkflowRunControl) error {
	if err := domain.CheckRunMoveOf(domain.RunKindWorkflow, row.state, domain.RunStatePaused); err != nil {
		return err
	}
	var generation int64
	if err := q.db.QueryRow(ctx, workflowPauseMoveSQL, runID, string(row.state)).Scan(&generation); err != nil {
		return err
	}
	out.To, out.Changed = domain.RunStatePaused, true
	if row.state != domain.RunStateWaiting {
		return nil
	}
	_, err := q.db.Exec(ctx, workflowPauseNoteSQL, runID, projectID, generation, row.waitsResolved)
	return err
}

// workflowPauseOfSQL reads the note of a pause from waiting, which holds only while the run is as the pause left it.
const workflowPauseOfSQL = `
SELECT ready_generation, waits_resolved FROM workflow_run_pauses WHERE run_id = $1::uuid`

// workflowResumeWaitingSQL sends a paused run back to the wait it was paused in.
var workflowResumeWaitingSQL = quietMoveRunsSQL(
	`SELECT id FROM runs WHERE id = $1::uuid AND kind = 'workflow' AND state = 'paused' FOR UPDATE`,
	`state = 'waiting', ready_generation = r.ready_generation + 1`,
	`SELECT count(*) FROM moved`,
)

// workflowResumeQueuedSQL queues a paused run. Its next call reads the journal and finds what changed meanwhile.
var workflowResumeQueuedSQL = quietMoveRunsSQL(
	`SELECT id FROM runs WHERE id = $1::uuid AND kind = 'workflow' AND state = 'paused' FOR UPDATE`,
	`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(), next_retry_at = NULL`,
	releasedRunsSelect(),
)

const workflowPauseForgetSQL = `DELETE FROM workflow_run_pauses WHERE run_id = $1::uuid`

// workflowResumeUnholdSQL ends the hold of a run that a person resumes (specs/workflowversion, rule 9). The flag
// would outlive the pause it marked, and a registration of the version would then end a later pause by a person.
const workflowResumeUnholdSQL = `
UPDATE run_attempts SET version_held = false
WHERE run_id = $1::uuid AND attempt_number = $2::int AND version_held`

// ResumeWorkflowRun resumes a workflow run of the scope. A running run with a pause request loses the request and its
// call goes on. A paused run goes back to waiting when it was paused while it waited and no wait of it resolved since,
// and to the queue in every other case: one call too many is cheap, a lost wake is not (specs/workflowcall, NoLostWake).
// announce sends the ready event of a queued run in the same transaction.
func (q *Queries) ResumeWorkflowRun(ctx context.Context, scope TenantScope, runID string, announce WorkflowQueuedAnnouncer) (WorkflowRunControl, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResumeWorkflowRun")
	defer span.End()

	bound, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowRunControl{}, fmt.Errorf("resume workflow run: %w", err)
	}
	var out WorkflowRunControl
	err = bound.runInTxAnnouncing(ctx, announce, func(ctx context.Context, tx *Queries) error {
		row, err := tx.lockWorkflowControl(ctx, runID, projectID, environmentID)
		if err != nil {
			return err
		}
		out = WorkflowRunControl{From: row.state, To: row.state, PauseRequested: row.pauseRequested}
		switch {
		case row.state.IsFinal():
			return ErrWorkflowRunFinal
		case row.state == domain.RunStateRunning && row.pauseRequested:
			if _, err := tx.db.Exec(ctx, workflowPauseFlagSQL, runID, row.attempt, false); err != nil {
				return err
			}
			out.PauseRequested, out.Changed = false, true
			return nil
		case row.state != domain.RunStatePaused:
			return ErrWorkflowRunNotPaused
		}
		return tx.resumeWorkflowRunNow(ctx, runID, row, announce, &out)
	})
	if err != nil {
		// out names the state of an ended run, so the caller can tell it with ErrWorkflowRunFinal.
		return out, fmt.Errorf("resume workflow run: %w", err)
	}
	return out, nil
}

func (q *Queries) resumeWorkflowRunNow(ctx context.Context, runID string, row workflowControlRow, announce WorkflowQueuedAnnouncer, out *WorkflowRunControl) error {
	toWaiting, err := q.workflowStillWaits(ctx, runID, row)
	if err != nil {
		return err
	}
	if _, err := q.db.Exec(ctx, workflowPauseForgetSQL, runID); err != nil {
		return err
	}
	if _, err := q.db.Exec(ctx, workflowResumeUnholdSQL, runID, row.attempt); err != nil {
		return err
	}
	out.Changed = true
	if toWaiting {
		var moved int
		if err := q.db.QueryRow(ctx, workflowResumeWaitingSQL, runID).Scan(&moved); err != nil {
			return err
		}
		out.To = domain.RunStateWaiting
		return nil
	}
	runs, err := queryReleasedRuns(ctx, q.db, workflowResumeQueuedSQL, runID)
	if err != nil {
		return err
	}
	out.To = domain.RunStateQueued
	if announce == nil || len(runs) == 0 {
		// The reconciler of the queue sends a ready event for a queued run that has none.
		return nil
	}
	return announce.AnnounceQueuedInTx(ctx, q.db, runs)
}

// workflowStillWaits reports whether a paused run may go back to its wait: it was paused while it waited, nothing
// moved it since (its claim number is the one of the pause), and no wait of it resolved since.
func (q *Queries) workflowStillWaits(ctx context.Context, runID string, row workflowControlRow) (bool, error) {
	var (
		generation int64
		waits      int32
	)
	err := q.db.QueryRow(ctx, workflowPauseOfSQL, runID).Scan(&generation, &waits)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return ResumesToWaiting(generation, int(waits), row.generation, row.waitsResolved, row.attemptOpen), nil
}

// ResumesToWaiting decides a resume from the note of a pause from waiting and the run as the resume finds it.
func ResumesToWaiting(pausedGeneration int64, pausedWaits int, generation int64, waits int, attemptOpen bool) bool {
	return attemptOpen && pausedGeneration == generation && pausedWaits == waits
}

// workflowCancelSQL cancels one unfinished workflow run of the project. It locks what an end of a child locks and
// closes the open attempt in the same statement, so a save after it is refused with run_ended (specs/deadline, rules 1
// and 2), and the cleanup run is created by the trigger of the move.
var workflowCancelSQL = moveRunsSQL(movesNoJobRun,
	`SELECT id FROM runs WHERE id = $3::uuid AND project_id = $4::uuid AND kind = 'workflow'
	   AND ($5::text = '' OR environment_id = NULLIF($5::text, '')::uuid)
	   AND state IN `+runUnfinishedStates+` ORDER BY id FOR UPDATE`,
	runCancelSet,
	`SELECT from_state FROM moved`,
)

// workflowRunStateSQL reads the state of a workflow run of the scope.
const workflowRunStateSQL = `
SELECT state FROM runs WHERE id = $1::uuid AND project_id = $2::uuid AND kind = 'workflow'
  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)`

// CancelWorkflowRun cancels a workflow run of the scope at once, whatever it is doing, and then every unfinished run
// below it, in one transaction. A call still under way hears of it at its next save, which is refused. A canceled run
// is left as it is; another ended run is ErrWorkflowRunFinal.
func (q *Queries) CancelWorkflowRun(ctx context.Context, scope TenantScope, runID, reason string, now time.Time) (WorkflowRunControl, error) {
	control, _, err := q.CancelWorkflowRunTree(ctx, scope, runID, reason, now)
	return control, err
}

// CancelWorkflowRunTree is CancelWorkflowRun that also returns the jobs of the runs it canceled below the run, each
// once: runs may wait for an end of them, and the caller releases those after the commit.
func (q *Queries) CancelWorkflowRunTree(ctx context.Context, scope TenantScope, runID, reason string, now time.Time) (WorkflowRunControl, []string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelWorkflowRunTree")
	defer span.End()

	bound, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowRunControl{}, nil, fmt.Errorf("cancel workflow run: %w", err)
	}
	var (
		out    WorkflowRunControl
		jobIDs []string
	)
	err = bound.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		var from string
		err := tx.db.QueryRow(ctx, workflowCancelSQL, now, reason, runID, projectID, environmentID).Scan(&from)
		if errors.Is(err, pgx.ErrNoRows) {
			return tx.workflowRunNotCanceled(ctx, runID, projectID, environmentID, &out)
		}
		if err != nil {
			return err
		}
		out = WorkflowRunControl{From: domain.RunStateName(from), To: domain.RunStateCanceled, Changed: true}
		below, err := tx.cancelDescendantsOf(ctx, []string{runID}, now, "parent run canceled", "")
		out.Children, jobIDs = below.Count, below.JobIDs
		return err
	})
	if err != nil {
		// out names the state of an ended run, so the caller can tell it with ErrWorkflowRunFinal.
		return out, nil, fmt.Errorf("cancel workflow run: %w", err)
	}
	return out, jobIDs, nil
}

// workflowRunNotCanceled tells why a cancel moved nothing: the run is not there, or it has ended.
func (q *Queries) workflowRunNotCanceled(ctx context.Context, runID, projectID, environmentID string, out *WorkflowRunControl) error {
	var state string
	err := q.db.QueryRow(ctx, workflowRunStateSQL, runID, projectID, environmentID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrRunNotFound
	}
	if err != nil {
		return err
	}
	*out = WorkflowRunControl{From: domain.RunStateName(state), To: domain.RunStateName(state)}
	if domain.RunStateName(state) == domain.RunStateCanceled {
		return nil
	}
	return ErrWorkflowRunFinal
}

// runIsWorkflowSQL reads whether a run of the project is a code-first workflow run.
//
// run-kinds: all. It reads the kind of a run of any kind.
const runIsWorkflowSQL = `SELECT kind = 'workflow' FROM runs WHERE id = $1::uuid AND project_id = $2::uuid`

// IsWorkflowRun reports whether a run of the scope is a code-first workflow run. A run outside the scope is
// ErrRunNotFound. The generic run routes refuse a workflow run, whose moves only its own routes make.
func (q *Queries) IsWorkflowRun(ctx context.Context, scope TenantScope, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.IsWorkflowRun")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("read run kind: %w", err)
	}
	var workflow bool
	err = q.db.QueryRow(ctx, runIsWorkflowSQL, runID, projectID).Scan(&workflow)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrRunNotFound
	}
	if err != nil {
		return false, fmt.Errorf("read run kind: %w", err)
	}
	return workflow, nil
}

// workflowCleanupRunSQL reads whether a workflow run of the project carries out the cleanups of another run. A
// cleanup run is created with triggered_by 'cleanup', which never changes.
const workflowCleanupRunSQL = `
SELECT triggered_by IS NOT DISTINCT FROM 'cleanup' FROM runs WHERE id = $1::uuid AND project_id = $2::uuid AND kind = 'workflow'`

// IsWorkflowCleanupRun reports whether a workflow run of the scope is a cleanup run. A run outside the scope, or of
// another kind, is ErrRunNotFound. A save on a worker stream has no call token, so this is where its cleanup flag
// comes from (specs/workflowcleanup, NoNewStep).
func (q *Queries) IsWorkflowCleanupRun(ctx context.Context, scope TenantScope, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.IsWorkflowCleanupRun")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("read cleanup run: %w", err)
	}
	var cleanup bool
	err = q.db.QueryRow(ctx, workflowCleanupRunSQL, runID, projectID).Scan(&cleanup)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrRunNotFound
	}
	if err != nil {
		return false, fmt.Errorf("read cleanup run: %w", err)
	}
	return cleanup, nil
}

// workflowTimeLeftSQL reads how long a workflow run of the project may still take, in microseconds by the clock of
// the database, which the deadline was written with. It is null for a run with no deadline.
const workflowTimeLeftSQL = `
SELECT (extract(epoch FROM deadline_at - clock_timestamp()) * 1000000)::bigint FROM runs
WHERE id = $1::uuid AND project_id = $2::uuid AND kind = 'workflow'`

// ReadWorkflowRunTimeLeft returns how long a workflow run of the scope may still take before it times out, negative past
// its deadline, and false for a run with no deadline. A run outside the scope, or of another kind, is ErrRunNotFound.
func (q *Queries) ReadWorkflowRunTimeLeft(ctx context.Context, scope TenantScope, runID string) (time.Duration, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadWorkflowRunTimeLeft")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, false, fmt.Errorf("read the time left of a run: %w", err)
	}
	var left *int64
	err = q.db.QueryRow(ctx, workflowTimeLeftSQL, runID, projectID).Scan(&left)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, ErrRunNotFound
	}
	if err != nil {
		return 0, false, fmt.Errorf("read the time left of a run: %w", err)
	}
	if left == nil {
		return 0, false, nil
	}
	return time.Duration(*left) * time.Microsecond, true, nil
}
