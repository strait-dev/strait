package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// WorkflowEvent is a stored event on a key that open waits may take.
type WorkflowEvent struct {
	ID         string
	ReceivedAt time.Time
	Payload    json.RawMessage
	// AnyEnvironment and EnvironmentID say which runs it reaches: every environment but ExceptEnvironmentIDs, or that one.
	AnyEnvironment       bool
	ExceptEnvironmentIDs []string
	EnvironmentID        *string
	// UsedBy are the runs asked about that took this event already.
	UsedBy []string
}

// WorkflowEventQuery names the events of one key that the open waits of some runs may take.
type WorkflowEventQuery struct {
	ProjectID, EventKey string
	// From is the creation of the oldest of the runs: no run takes an event stored before it was created.
	From time.Time
	// RunIDs are the runs whose use of each event is returned.
	RunIDs []string
}

// workflowEventCandidatesOfRunsSQL reads a page of the events of a key, oldest first, after a place, with the
// runs asked about that took each one. The caller pairs them with waits: an event counts from the creation of
// the run, reaches it when it reaches every environment or the run's own, and is taken once in a run.
const workflowEventCandidatesOfRunsSQL = `
WITH page AS (
	SELECT e.id, e.received_at, e.payload, e.any_environment, e.environment_id, e.except_environment_ids
	FROM events e
	WHERE e.project_id = $1::uuid AND e.event_key = $2 AND e.received_at >= $3 AND e.reaches_jobs
	  AND (e.received_at, e.id) > ($5::timestamptz, $6::uuid)
	ORDER BY e.received_at, e.id
	LIMIT $7
),
used AS (
	SELECT u.matched_event_id AS id, array_agg(u.run_id::text) AS runs
	FROM workflow_run_waits u
	WHERE u.project_id = $1::uuid AND u.run_id = ANY($4::uuid[]) AND u.matched_event_id IN (SELECT id FROM page)
	GROUP BY u.matched_event_id
)
SELECT p.id::text, p.received_at, p.payload::text, p.any_environment, p.environment_id::text, p.except_environment_ids::text[],
	COALESCE(u.runs, '{}')
FROM page p LEFT JOIN used u ON u.id = p.id
ORDER BY p.received_at, p.id`

// ListWorkflowEventCandidates returns a page of the events of a key that the open waits of the runs named may
// take, oldest first, after the place after (nil for the start), each with the runs that took it already. One
// read serves every wait on the key, so a block of waits costs one read and not one for each wait. The caller
// holds the runs.
func (q *Queries) ListWorkflowEventCandidates(ctx context.Context, query WorkflowEventQuery, after *WorkflowEvent, limit int) ([]WorkflowEvent, error) {
	afterAt, afterID := time.Time{}, uuid.Nil.String()
	if after != nil {
		afterAt, afterID = after.ReceivedAt, after.ID
	}
	rows, err := q.db.Query(ctx, workflowEventCandidatesOfRunsSQL, query.ProjectID, query.EventKey, query.From,
		query.RunIDs, afterAt, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list event candidates: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WorkflowEvent, error) {
		var (
			e       WorkflowEvent
			payload *string
		)
		err := row.Scan(&e.ID, &e.ReceivedAt, &payload, &e.AnyEnvironment, &e.EnvironmentID, &e.ExceptEnvironmentIDs, &e.UsedBy)
		e.Payload = rawOf(payload)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("list event candidates: %w", err)
	}
	return events, nil
}

// Reaches reports whether the event may end a wait of the run: stored after the run was created, sent to every
// environment but not excepting the run's, or to the run's.
func (e *WorkflowEvent) Reaches(wait *OpenWorkflowWait) bool {
	if e.ReceivedAt.Before(wait.RunCreatedAt) {
		return false
	}
	if e.AnyEnvironment {
		return wait.RunEnvironmentID == nil || !slices.Contains(e.ExceptEnvironmentIDs, *wait.RunEnvironmentID)
	}
	if e.EnvironmentID == nil || wait.RunEnvironmentID == nil {
		return e.EnvironmentID == nil && wait.RunEnvironmentID == nil
	}
	return *e.EnvironmentID == *wait.RunEnvironmentID
}

// ResolveWorkflowWaits applies the results of waits whose runs the caller locked with LockWorkflowRuns, and
// returns the runs it queued. A result for a wait that is not open, or for a step already decided, does nothing.
// A waiting run with a result goes to the queue, due now, so the leader of due runs gives it its ready event; a
// running run hears of it in the reply to its next save or at the end of its call; a final run takes nothing.
//
// A block costs the same few statements whatever its number of runs (design.md section 5): one closes the first
// wait of each step, one closes the other waits of those steps, one writes the journal rows, and one MoveRuns
// queues the runs. Each takes its rows in run id order; the runs and their attempts are locked already.
func (q *Queries) ResolveWorkflowWaits(ctx context.Context, states map[string]domain.RunStateName, results []WorkflowWaitResult) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResolveWorkflowWaits")
	defer span.End()

	live := make([]WorkflowWaitResult, 0, len(results))
	var ended []string
	for i := range results {
		state, ok := states[results[i].RunID]
		switch {
		case !ok:
		case state.IsFinal():
			ended = append(ended, results[i].RunID)
		default:
			live = append(live, results[i])
		}
	}
	if err := q.closeWorkflowWaitsOfEndedRuns(ctx, ended); err != nil {
		return nil, err
	}
	// The results of a run keep the order given, and the runs go in id order.
	slices.SortStableFunc(live, func(a, b WorkflowWaitResult) int { return strings.Compare(a.RunID, b.RunID) })
	closed, err := q.closeFirstWaits(ctx, live)
	if err != nil || len(closed) == 0 {
		return nil, err
	}
	if err := q.takeWaitResultsOfRuns(ctx, closed, live); err != nil {
		return nil, err
	}
	written, err := q.writeWaitResults(ctx, closed, live)
	if err != nil {
		return nil, err
	}
	return q.queueWorkflowRuns(ctx, states, written)
}

// closedWait is a wait that a result closed: the journal row it belongs to and its branch of a select.
type closedWait struct {
	key   uuid.UUID
	label string
}

// workflowWaitCloseSQL closes the waits that got a result, one for each step of a run: the first one in order
// wins, so a select is decided by one of its waits.
const workflowWaitCloseSQL = `
WITH asked AS (
	SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::uuid[]) WITH ORDINALITY AS k(run_id, id, state, event, ord)
),
first AS (
	SELECT DISTINCT ON (w.run_id, w.step_key) k.id, k.state, k.event
	FROM asked k JOIN workflow_run_waits w ON w.id = k.id AND w.run_id = k.run_id AND w.state = 'open'
	ORDER BY w.run_id, w.step_key, k.ord
)
UPDATE workflow_run_waits w SET state = f.state, matched_event_id = f.event, closed_at = now()
FROM first f
WHERE w.id = f.id AND w.state = 'open'
RETURNING w.id::text, w.step_key, w.label`

// closeFirstWaits closes the open waits the results name, the first for each step, and returns them by id.
func (q *Queries) closeFirstWaits(ctx context.Context, results []WorkflowWaitResult) (map[string]closedWait, error) {
	n := len(results)
	if n == 0 {
		return map[string]closedWait{}, nil
	}
	runs, ids, waitStates, events := make([]string, n), make([]string, n), make([]string, n), make([]*string, n)
	for i := range results {
		runs[i], ids[i], waitStates[i] = results[i].RunID, results[i].WaitID, results[i].WaitState
		if results[i].MatchedEventID != "" {
			events[i] = &results[i].MatchedEventID
		}
	}
	rows, err := q.db.Query(ctx, workflowWaitCloseSQL, runs, ids, waitStates, events)
	if err != nil {
		return nil, fmt.Errorf("close waits: %w", err)
	}
	defer rows.Close()
	ended := make(map[string]closedWait, n)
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

// takeWaitResultsOfRuns makes each run the owner of the large values its closed waits copy, one run at a time.
// results is in run id order; a result whose value cannot be taken is rewritten in place.
func (q *Queries) takeWaitResultsOfRuns(ctx context.Context, closed map[string]closedWait, results []WorkflowWaitResult) error {
	for start := 0; start < len(results); {
		end := start + 1
		for end < len(results) && results[end].RunID == results[start].RunID {
			end++
		}
		if err := q.takeWaitResults(ctx, results[start].RunID, closed, results[start:end]); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// workflowWaitLosersSQL closes the other open waits of the steps of runs that just got their result: those of a
// select, which take nothing after it (specs/workflowwait, rule 9). A child of a closed invoke is canceled after
// the commit, by the timer each such run gets.
var workflowWaitLosersSQL = `
WITH losers AS (
	UPDATE workflow_run_waits w SET state = 'canceled', closed_at = now()
	FROM unnest($1::uuid[], $2::uuid[]) AS k(run_id, step_key)
	WHERE w.run_id = k.run_id AND w.step_key = k.step_key AND w.state = 'open'
	RETURNING w.run_id, w.kind, w.project_id, w.environment_id
)
` + timerInsert(`SELECT DISTINCT ON (run_id) 'workflow_cancel_children', run_id::text, project_id, environment_id, now()
	FROM losers WHERE kind = 'invoke' ORDER BY run_id`)

// closeSelectLosers closes the other open waits of the steps named, each a run and a step key, in one statement.
func (q *Queries) closeSelectLosers(ctx context.Context, runIDs []string, keys []uuid.UUID) error {
	if _, err := q.db.Exec(ctx, workflowWaitLosersSQL, runIDs, keys); err != nil {
		return fmt.Errorf("close the other waits of a select: %w", err)
	}
	return nil
}

// workflowWaitJournalSQL writes the results of waits on their journal rows and numbers them, in each run, after
// the last wait of the run that resolved, on its last attempt, which the reply to the next save of a call reads.
// The attempts are locked already. A row that is no longer waiting keeps what it has. A select row names the
// branch that decided it. It returns the runs that had a row written.
const workflowWaitJournalSQL = `
WITH asked AS (
	SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bool[], $8::text[])
		WITH ORDINALITY AS k(run_id, step_key, state, result, result_ref, error, timed_out, label, ord)
),
open AS MATERIALIZED (
	SELECT k.*, row_number() OVER (PARTITION BY k.run_id ORDER BY k.ord) AS rank
	FROM asked k JOIN workflow_run_steps s ON s.run_id = k.run_id AND s.step_key = k.step_key
	WHERE s.state = 'waiting'
),
last AS (
	SELECT DISTINCT ON (a.run_id) a.id, a.run_id, a.waits_resolved FROM run_attempts a
	WHERE a.run_id = ANY($9::uuid[])
	ORDER BY a.run_id, a.attempt_number DESC
),
added AS (
	SELECT run_id, count(*) AS n FROM open GROUP BY run_id
),
base AS MATERIALIZED (
	SELECT r.run_id,
		GREATEST(l.waits_resolved,
			COALESCE((SELECT max(s.resolved_seq) FROM workflow_run_steps s WHERE s.run_id = r.run_id), 0)) AS n,
		COALESCE(c.n, 0) AS added
	FROM unnest($9::uuid[]) AS r(run_id) LEFT JOIN last l ON l.run_id = r.run_id LEFT JOIN added c ON c.run_id = r.run_id
),
counted AS (
	UPDATE run_attempts a SET waits_resolved = b.n + b.added
	FROM last l JOIN base b ON b.run_id = l.run_id
	WHERE a.id = l.id
),
written AS (
	UPDATE workflow_run_steps s SET
		state = o.state, result = o.result::json, result_ref = o.result_ref::json, error = o.error::json,
		result_size = COALESCE(octet_length(o.result), 0), timed_out = o.timed_out,
		decided_by = CASE WHEN s.kind = 'select' THEN NULLIF(o.label, '') ELSE s.decided_by END,
		first_failed_at = CASE WHEN o.state = 'failed' THEN now() ELSE s.first_failed_at END,
		resolved_seq = b.n + o.rank
	FROM open o JOIN base b ON b.run_id = o.run_id
	WHERE s.run_id = o.run_id AND s.step_key = o.step_key AND s.state = 'waiting'
	RETURNING s.run_id
)
SELECT DISTINCT run_id::text FROM written ORDER BY 1`

// writeWaitResults closes the other waits of the decided steps, then writes the journal rows of the closed waits
// (waits before the journal, specs/workflowwaitlocks rule 1), a statement each for every run, and returns the
// runs that had a row written, in id order.
func (q *Queries) writeWaitResults(ctx context.Context, closed map[string]closedWait, results []WorkflowWaitResult) ([]string, error) {
	n := len(closed)
	var (
		runIDs                          = make([]string, 0, n)
		keys                            = make([]uuid.UUID, 0, n)
		stepStates, labels              = make([]string, 0, n), make([]string, 0, n)
		resultTexts, refTexts, errTexts = make([]*string, 0, n), make([]*string, 0, n), make([]*string, 0, n)
		timedOut                        = make([]bool, 0, n)
		runs                            []string
	)
	for i := range results {
		r := &results[i]
		c, ok := closed[r.WaitID]
		if !ok {
			continue
		}
		if len(runs) == 0 || runs[len(runs)-1] != r.RunID {
			runs = append(runs, r.RunID)
		}
		runIDs, keys, stepStates, labels = append(runIDs, r.RunID), append(keys, c.key), append(stepStates, r.StepState),
			append(labels, c.label)
		resultTexts, refTexts, errTexts = append(resultTexts, jsonText(r.Result)), append(refTexts, jsonText(r.ResultRef)),
			append(errTexts, jsonText(r.Error))
		timedOut = append(timedOut, r.TimedOut)
	}
	if err := q.closeSelectLosers(ctx, runIDs, keys); err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, workflowWaitJournalSQL, runIDs, keys, stepStates, resultTexts, refTexts, errTexts,
		timedOut, labels, runs)
	if err != nil {
		return nil, fmt.Errorf("write the results of waits: %w", err)
	}
	written, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("write the results of waits: %w", err)
	}
	return written, nil
}

// queueWorkflowRuns moves the waiting runs among those named to the queue, due now, in one MoveRuns, and returns
// them. A run that is running or paused stays where it is.
func (q *Queries) queueWorkflowRuns(ctx context.Context, states map[string]domain.RunStateName, runs []string) ([]string, error) {
	moves := make([]RunMove, 0, len(runs))
	now := time.Now()
	for _, runID := range runs {
		if states[runID] == domain.RunStateWaiting {
			moves = append(moves, RunMove{
				RunID: runID, From: domain.RunStateWaiting, To: domain.RunStateQueued,
				Fields: RunFields{NextRetryAt: WriteTime(now)},
			})
		}
	}
	if len(moves) == 0 {
		return nil, nil
	}
	results, err := q.MoveRuns(ctx, moves)
	if err == nil {
		err = errors.Join(results...)
	}
	if err != nil {
		return nil, fmt.Errorf("queue workflow runs whose wait resolved: %w", err)
	}
	queued := make([]string, len(moves))
	for i := range moves {
		queued[i] = moves[i].RunID
	}
	return queued, nil
}

// closeWorkflowWaitsOfEndedRunsSQL closes the open waits of runs that ended, and gives each that had an invoke the
// timer that cancels its children after the commit, each in a transaction of its own.
var closeWorkflowWaitsOfEndedRunsSQL = `
WITH closed AS (
	UPDATE workflow_run_waits SET state = 'canceled', closed_at = now()
	WHERE run_id = ANY($1::uuid[]) AND state = 'open'
	RETURNING run_id, kind, project_id, environment_id
)
` + timerInsert(`SELECT DISTINCT ON (run_id) 'workflow_cancel_children', run_id::text, project_id, environment_id, now()
	FROM closed WHERE kind = 'invoke' ORDER BY run_id`)

// closeWorkflowWaitsOfEndedRuns closes the open waits of the runs named, which ended, in one statement.
func (q *Queries) closeWorkflowWaitsOfEndedRuns(ctx context.Context, runIDs []string) error {
	if len(runIDs) == 0 {
		return nil
	}
	ids := slices.Clone(runIDs)
	slices.Sort(ids)
	if _, err := q.db.Exec(ctx, closeWorkflowWaitsOfEndedRunsSQL, slices.Compact(ids)); err != nil {
		return fmt.Errorf("close waits of ended runs: %w", err)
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
	return q.closeWorkflowWaitsOfEndedRuns(ctx, ids)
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
