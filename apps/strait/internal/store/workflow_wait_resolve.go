package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The result of a wait (an event, a timer, a child) is one transaction that holds the run's row
// (specs/workflowwait, rules 8 to 12). It closes the wait WHERE it is open, writes the journal row, and moves a
// waiting run to the queue. A wait that is no longer open is left alone, so a late or repeated timer changes
// nothing. The first result of a select closes its other waits in the same transaction.

// WorkflowWaitResult is the end of one wait.
type WorkflowWaitResult struct {
	WaitID, RunID string
	// WaitState is resolved, expired or canceled.
	WaitState string
	// MatchedEventID is the event a wait for an event took.
	MatchedEventID string
	// StepState is the state of the journal row: completed or failed.
	StepState string
	Result    json.RawMessage
	ResultRef json.RawMessage
	// FromRunID is the run whose result ResultRef copies, the child of an invoke. The parent takes the value from
	// it, so it never refers to a value of another run it cannot reach.
	FromRunID string
	Error     json.RawMessage
	TimedOut  bool
}

// OpenWorkflowWait is an open wait, as the one that resolves it reads it under the lock of its run.
type OpenWorkflowWait struct {
	ID, RunID   string
	StepKey     uuid.UUID
	Label, Kind string
	ProjectID   string
	EventKey    string
	Filter      json.RawMessage
	// Due says the due time of the wait passed by the clock of the database.
	Due        bool
	ChildRunID string
	// RunCreatedAt and RunEnvironmentID are those of the run, which events count from and must reach.
	RunCreatedAt     time.Time
	RunEnvironmentID *string
}

const workflowRunsLockSQL = `
SELECT r.id::text, r.state FROM runs r
WHERE r.id = ANY($1::uuid[]) AND r.kind = 'workflow'
ORDER BY r.id
FOR NO KEY UPDATE`

// LockWorkflowRuns locks workflow runs in id order, then their last attempts in the same order, and returns the
// state of each (specs/workflowwaitlocks, rules 1 and 4).
func (q *Queries) LockWorkflowRuns(ctx context.Context, runIDs []string) (map[string]domain.RunStateName, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockWorkflowRuns")
	defer span.End()

	ids := slices.Clone(runIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	rows, err := q.db.Query(ctx, workflowRunsLockSQL, ids)
	if err != nil {
		return nil, fmt.Errorf("lock workflow runs: %w", err)
	}
	states := make(map[string]domain.RunStateName, len(ids))
	for rows.Next() {
		var id, state string
		if err := rows.Scan(&id, &state); err != nil {
			rows.Close()
			return nil, fmt.Errorf("lock workflow runs: %w", err)
		}
		states[id] = domain.RunStateName(state)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock workflow runs: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		SELECT a.id FROM run_attempts a
		WHERE a.id IN (
			SELECT DISTINCT ON (l.run_id) l.id FROM run_attempts l WHERE l.run_id = ANY($1::uuid[])
			ORDER BY l.run_id, l.attempt_number DESC)
		ORDER BY a.run_id
		FOR NO KEY UPDATE`, ids); err != nil {
		return nil, fmt.Errorf("lock attempts of workflow runs: %w", err)
	}
	return states, nil
}

const openWorkflowWaitColumns = `w.id::text, w.run_id::text, w.step_key, w.label, w.kind, w.project_id::text,
	COALESCE(w.event_key, ''), w.filter::text, w.due_at IS NOT NULL AND w.due_at <= now(),
	COALESCE(w.child_run_id::text, ''), r.created_at, r.environment_id::text`

// ReadOpenWorkflowWaits reads the open waits named, after their runs are locked, in a statement of its own, so it
// sees what committed while the lock was awaited.
func (q *Queries) ReadOpenWorkflowWaits(ctx context.Context, waitIDs []string) ([]OpenWorkflowWait, error) {
	return q.readOpenWorkflowWaits(ctx, `
		SELECT `+openWorkflowWaitColumns+`
		FROM workflow_run_waits w JOIN runs r ON r.id = w.run_id AND r.kind = 'workflow'
		WHERE w.id = ANY($1::uuid[]) AND w.state = 'open'
		ORDER BY w.run_id, w.opened_at, w.id`, waitIDs)
}

// ReadOpenEventWaitsOfRuns reads the open event waits of runs on the keys named, oldest first in each run.
func (q *Queries) ReadOpenEventWaitsOfRuns(ctx context.Context, runIDs, eventKeys []string) ([]OpenWorkflowWait, error) {
	return q.readOpenWorkflowWaits(ctx, `
		SELECT `+openWorkflowWaitColumns+`
		FROM workflow_run_waits w JOIN runs r ON r.id = w.run_id AND r.kind = 'workflow'
		WHERE w.run_id = ANY($1::uuid[]) AND w.state = 'open' AND w.kind = 'event' AND w.event_key = ANY($2::text[])
		ORDER BY w.run_id, w.opened_at, w.id`, runIDs, eventKeys)
}

func (q *Queries) readOpenWorkflowWaits(ctx context.Context, query string, args ...any) ([]OpenWorkflowWait, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read open workflow waits: %w", err)
	}
	waits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OpenWorkflowWait, error) {
		var (
			w      OpenWorkflowWait
			filter *string
		)
		err := row.Scan(&w.ID, &w.RunID, &w.StepKey, &w.Label, &w.Kind, &w.ProjectID, &w.EventKey, &filter, &w.Due,
			&w.ChildRunID, &w.RunCreatedAt, &w.RunEnvironmentID)
		w.Filter = rawOf(filter)
		return w, err
	})
	if err != nil {
		return nil, fmt.Errorf("read open workflow waits: %w", err)
	}
	return waits, nil
}

// WorkflowEvent is a stored event a wait may take.
type WorkflowEvent struct {
	ID         string
	ReceivedAt time.Time
	Payload    json.RawMessage
}

// ListWorkflowEventCandidates returns the events the wait may take, oldest first, after the place after (nil for
// the start). The caller holds the run.
func (q *Queries) ListWorkflowEventCandidates(ctx context.Context, wait OpenWorkflowWait, after *WorkflowEvent, limit int) ([]WorkflowEvent, error) {
	afterAt, afterID := time.Time{}, uuid.Nil.String()
	if after != nil {
		afterAt, afterID = after.ReceivedAt, after.ID
	}
	rows, err := q.db.Query(ctx, workflowEventCandidatesSQL, wait.ProjectID, wait.EventKey, wait.RunCreatedAt,
		wait.RunEnvironmentID, wait.RunID, afterAt, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list event candidates: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WorkflowEvent, error) {
		var (
			e       WorkflowEvent
			payload *string
		)
		err := row.Scan(&e.ID, &e.ReceivedAt, &payload)
		e.Payload = rawOf(payload)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("list event candidates: %w", err)
	}
	return events, nil
}

// ResolveWorkflowWaits applies the results of waits whose runs the caller locked with LockWorkflowRuns, and
// returns the runs it queued. A result for a wait that is not open, or for a step already decided, does nothing.
// A waiting run with a result goes to the queue, due now, so the leader of due runs gives it its ready event; a
// running run hears of it in the reply to its next save or at the end of its call; a final run takes nothing.
func (q *Queries) ResolveWorkflowWaits(ctx context.Context, states map[string]domain.RunStateName, results []WorkflowWaitResult) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResolveWorkflowWaits")
	defer span.End()

	runs, byRun := resultsByRun(results)
	var queued []string
	for _, runID := range runs {
		state, ok := states[runID]
		if !ok {
			continue
		}
		woke, err := q.resolveOneRun(ctx, runID, state, byRun[runID])
		if err != nil {
			return nil, err
		}
		if woke {
			queued = append(queued, runID)
		}
	}
	return queued, nil
}

// resultsByRun groups results by their run, the runs in id order and the results of each in the order given.
func resultsByRun(results []WorkflowWaitResult) (runs []string, byRun map[string][]WorkflowWaitResult) {
	byRun = make(map[string][]WorkflowWaitResult)
	for i := range results {
		run := results[i].RunID
		if _, ok := byRun[run]; !ok {
			runs = append(runs, run)
		}
		byRun[run] = append(byRun[run], results[i])
	}
	slices.Sort(runs)
	return runs, byRun
}

// resolveOneRun applies the results of one locked run, and reports whether it queued the run.
func (q *Queries) resolveOneRun(ctx context.Context, runID string, state domain.RunStateName, results []WorkflowWaitResult) (bool, error) {
	if state.IsFinal() {
		return false, q.closeWorkflowWaitsOfEndedRun(ctx, runID)
	}
	resolved, err := q.resolveRunWaits(ctx, runID, results)
	if err != nil || resolved == 0 || state != domain.RunStateWaiting {
		return false, err
	}
	if err := q.queueWorkflowRun(ctx, runID); err != nil {
		return false, err
	}
	return true, nil
}

// closedWait is a wait that a result closed: the journal row it belongs to and its branch of a select.
type closedWait struct {
	key   uuid.UUID
	label string
}

// resolveRunWaits closes the waits of one run and writes their journal rows, and returns how many rows it ended.
func (q *Queries) resolveRunWaits(ctx context.Context, runID string, results []WorkflowWaitResult) (int, error) {
	ended, err := q.closeFirstWaits(ctx, runID, results)
	if err != nil || len(ended) == 0 {
		return 0, err
	}
	if err := q.takeWaitResults(ctx, runID, ended, results); err != nil {
		return 0, err
	}
	var (
		keys                            []uuid.UUID
		stepStates, labels              []string
		resultTexts, refTexts, errTexts []*string
		timedOut                        []bool
	)
	for i := range results {
		r := &results[i]
		c, ok := ended[r.WaitID]
		if !ok {
			continue
		}
		keys, stepStates, labels = append(keys, c.key), append(stepStates, r.StepState), append(labels, c.label)
		resultTexts, refTexts, errTexts = append(resultTexts, jsonText(r.Result)), append(refTexts, jsonText(r.ResultRef)),
			append(errTexts, jsonText(r.Error))
		timedOut = append(timedOut, r.TimedOut)
	}
	if err := q.closeSelectLosers(ctx, runID, keys); err != nil {
		return 0, err
	}
	tag, err := q.db.Exec(ctx, workflowWaitJournalSQL, runID, keys, stepStates, resultTexts, refTexts, errTexts, timedOut, labels)
	if err != nil {
		return 0, fmt.Errorf("write the results of waits: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// workflowWaitCloseSQL closes the waits that got a result, one for each step: the first one in order wins, so a
// select is decided by one of its waits.
const workflowWaitCloseSQL = `
WITH asked AS (
	SELECT * FROM unnest($2::uuid[], $3::text[], $4::uuid[]) WITH ORDINALITY AS k(id, state, event, ord)
),
first AS (
	SELECT DISTINCT ON (w.step_key) k.id, k.state, k.event
	FROM asked k JOIN workflow_run_waits w ON w.id = k.id AND w.run_id = $1::uuid AND w.state = 'open'
	ORDER BY w.step_key, k.ord
)
UPDATE workflow_run_waits w SET state = f.state, matched_event_id = f.event, closed_at = now()
FROM first f
WHERE w.id = f.id AND w.state = 'open'
RETURNING w.id::text, w.step_key, w.label`

// closeFirstWaits closes the open waits the results name, the first for each step, and returns them by id.
func (q *Queries) closeFirstWaits(ctx context.Context, runID string, results []WorkflowWaitResult) (map[string]closedWait, error) {
	n := len(results)
	ids, waitStates, events := make([]string, n), make([]string, n), make([]*string, n)
	for i := range results {
		ids[i], waitStates[i] = results[i].WaitID, results[i].WaitState
		if results[i].MatchedEventID != "" {
			events[i] = &results[i].MatchedEventID
		}
	}
	rows, err := q.db.Query(ctx, workflowWaitCloseSQL, runID, ids, waitStates, events)
	if err != nil {
		return nil, fmt.Errorf("close waits: %w", err)
	}
	defer rows.Close()
	ended := map[string]closedWait{}
	for rows.Next() {
		var (
			id string
			c  closedWait
		)
		if err := rows.Scan(&id, &c.key, &c.label); err != nil {
			return nil, fmt.Errorf("close waits: %w", err)
		}
		ended[id] = c
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("close waits: %w", err)
	}
	return ended, nil
}

// workflowWaitJournalSQL writes the results of waits on their journal rows and numbers them after the last wait
// of the run that resolved, on its last attempt, which the reply to the next save of a call reads. The attempt is
// locked already. A row that is no longer waiting keeps what it has. A select row names the branch that decided
// it.
const workflowWaitJournalSQL = `
WITH asked AS (
	SELECT * FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bool[], $8::text[])
		WITH ORDINALITY AS k(step_key, state, result, result_ref, error, timed_out, label, ord)
),
open AS MATERIALIZED (
	SELECT k.*, row_number() OVER (ORDER BY k.ord) AS rank
	FROM asked k JOIN workflow_run_steps s ON s.run_id = $1::uuid AND s.step_key = k.step_key
	WHERE s.state = 'waiting'
),
last AS (
	SELECT id, waits_resolved FROM run_attempts WHERE run_id = $1::uuid ORDER BY attempt_number DESC LIMIT 1
),
base AS (
	SELECT GREATEST((SELECT waits_resolved FROM last),
		COALESCE((SELECT max(resolved_seq) FROM workflow_run_steps WHERE run_id = $1::uuid), 0)) AS n
),
counted AS (
	UPDATE run_attempts a SET waits_resolved = (SELECT n FROM base) + (SELECT count(*) FROM open)
	FROM last WHERE a.id = last.id
)
UPDATE workflow_run_steps s SET
	state = o.state, result = o.result::json, result_ref = o.result_ref::json, error = o.error::json,
	result_size = COALESCE(octet_length(o.result), 0), timed_out = o.timed_out,
	decided_by = CASE WHEN s.kind = 'select' THEN NULLIF(o.label, '') ELSE s.decided_by END,
	first_failed_at = CASE WHEN o.state = 'failed' THEN now() ELSE s.first_failed_at END,
	resolved_seq = (SELECT n FROM base) + o.rank
FROM open o
WHERE s.run_id = $1::uuid AND s.step_key = o.step_key AND s.state = 'waiting'`

// closeSelectLosers closes the other open waits of the steps that just got their result: those of a select, which
// take nothing after it (specs/workflowwait, rule 9). A child of a closed invoke is canceled after the commit.
func (q *Queries) closeSelectLosers(ctx context.Context, runID string, keys []uuid.UUID) error {
	var children int
	if err := q.db.QueryRow(ctx, `
		WITH losers AS (
			UPDATE workflow_run_waits SET state = 'canceled', closed_at = now()
			WHERE run_id = $1::uuid AND step_key = ANY($2::uuid[]) AND state = 'open'
			RETURNING id, kind, project_id, environment_id
		),
		cancel AS (`+timerInsert(`SELECT DISTINCT 'workflow_cancel_children', $1::text, project_id, environment_id, now()
			FROM losers WHERE kind = 'invoke'`)+`)
		SELECT count(*) FROM losers WHERE kind = 'invoke'`, runID, keys).Scan(&children); err != nil {
		return fmt.Errorf("close the other waits of a select: %w", err)
	}
	return nil
}

// closeWorkflowWaitsOfEndedRun closes the open waits of a run that ended. Its children are canceled after the
// commit, each in a transaction of its own.
func (q *Queries) closeWorkflowWaitsOfEndedRun(ctx context.Context, runID string) error {
	if _, err := q.db.Exec(ctx, `
		WITH closed AS (
			UPDATE workflow_run_waits SET state = 'canceled', closed_at = now()
			WHERE run_id = $1::uuid AND state = 'open'
			RETURNING kind, project_id, environment_id
		)
		`+timerInsert(`SELECT DISTINCT 'workflow_cancel_children', $1::text, project_id, environment_id, now()
			FROM closed WHERE kind = 'invoke'`), runID); err != nil {
		return fmt.Errorf("close waits of an ended run: %w", err)
	}
	return nil
}

// queueWorkflowRun moves a waiting run to the queue, due now.
func (q *Queries) queueWorkflowRun(ctx context.Context, runID string) error {
	results, err := q.MoveRuns(ctx, []RunMove{{
		RunID: runID, From: domain.RunStateWaiting, To: domain.RunStateQueued,
		Fields: map[string]any{fieldNextRetryAt: time.Now()},
	}})
	if err == nil {
		err = errors.Join(results...)
	}
	if err != nil {
		return fmt.Errorf("queue workflow run whose wait resolved: %w", err)
	}
	return nil
}

// CloseWorkflowWaitsOfEndedRuns closes the open waits of the runs named that have ended, under their locks, and
// gives each that had an invoke the timer that cancels its children.
func (q *Queries) CloseWorkflowWaitsOfEndedRuns(ctx context.Context, states map[string]domain.RunStateName) error {
	ids := make([]string, 0, len(states))
	for id, state := range states {
		if state.IsFinal() {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		if err := q.closeWorkflowWaitsOfEndedRun(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// RearmWorkflowTimer writes a timer again, for a block of work that goes on in the next batch.
func (q *Queries) RearmWorkflowTimer(ctx context.Context, kind TimerKind, subjectID, projectID string, fireAt time.Time) error {
	if _, err := q.db.Exec(ctx, timerInsert(`SELECT $1::text, $2::text, $3::uuid, NULL::uuid, $4::timestamptz`),
		kind, subjectID, projectID, fireAt); err != nil {
		return fmt.Errorf("rearm workflow timer: %w", err)
	}
	return nil
}

// RunsOfWorkflowWaits returns the run of each wait named, read without a lock, so the caller can lock the runs
// in id order before it reads the waits again.
func (q *Queries) RunsOfWorkflowWaits(ctx context.Context, waitIDs []string) (map[string]string, error) {
	rows, err := q.db.Query(ctx, `SELECT id::text, run_id::text FROM workflow_run_waits WHERE id = ANY($1::uuid[])`, waitIDs)
	if err != nil {
		return nil, fmt.Errorf("read runs of waits: %w", err)
	}
	defer rows.Close()
	runs := make(map[string]string, len(waitIDs))
	for rows.Next() {
		var id, run string
		if err := rows.Scan(&id, &run); err != nil {
			return nil, fmt.Errorf("read runs of waits: %w", err)
		}
		runs[id] = run
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read runs of waits: %w", err)
	}
	return runs, nil
}

// RearmWorkflowWaitTimers gives the open waits named whose due time is still ahead their timer again. A timer
// never ends a wait before its due time by the clock of the database (specs/workflowwait, rule 11).
func (q *Queries) RearmWorkflowWaitTimers(ctx context.Context, waitIDs []string) error {
	if _, err := q.db.Exec(ctx, timerInsert(`SELECT 'workflow_wait', id::text, project_id, environment_id, due_at
		FROM workflow_run_waits WHERE id = ANY($1::uuid[]) AND state = 'open' AND due_at > now()`), waitIDs); err != nil {
		return fmt.Errorf("rearm wait timers: %w", err)
	}
	return nil
}

// valueUnavailableError is the step error of a result whose large value its run could not take.
const valueUnavailableError = `{"type":"strait.value_unavailable","message":"the result names a value this run cannot use","retry":false}`

// takeWaitResults makes the run the owner of each large value a result of its waits copies into its journal, in the
// transaction that writes the rows (design.md section 8 item 6, specs/bigvalue TakeOnCopy): the value then lives
// until this run is deleted too. The value must be one the run the result comes from uploaded or owns, in the
// project of this run. A result whose value cannot be taken is written as a failed step with no reference.
func (q *Queries) takeWaitResults(ctx context.Context, runID string, ended map[string]closedWait, results []WorkflowWaitResult) error {
	var projectID string
	for i := range results {
		r := &results[i]
		if _, ok := ended[r.WaitID]; !ok || r.ResultRef == nil {
			continue
		}
		if projectID == "" {
			// run-kinds: workflow. The caller holds the run locked.
			if err := q.db.QueryRow(ctx, `SELECT project_id::text FROM runs WHERE id = $1::uuid`, runID).Scan(&projectID); err != nil {
				return fmt.Errorf("read the project of a workflow run: %w", err)
			}
		}
		err := takeWaitResult(ctx, q.db, projectID, runID, r)
		if err == nil {
			continue
		}
		if !bigValueRefused(err) {
			return err
		}
		r.StepState, r.Result, r.ResultRef, r.Error = StepStateFailed, nil, nil, json.RawMessage(valueUnavailableError)
	}
	return nil
}

func takeWaitResult(ctx context.Context, tx DBTX, projectID, runID string, r *WorkflowWaitResult) error {
	var ref domain.ValueRef
	if err := json.Unmarshal(r.ResultRef, &ref); err != nil {
		return BigValueNotFound("")
	}
	from := []ValueOwner{RunValueOwner(projectID, runID)}
	if r.FromRunID != "" {
		from = append(from, RunValueOwner(projectID, r.FromRunID))
	}
	return TakeBigValues(ctx, tx, RunValueOwner(projectID, runID), from, ref)
}
