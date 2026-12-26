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
)

// The step journal of a code-first workflow run: one row of workflow_run_steps for each step its code reached.
// Only a save of the call that holds the run adds a row (specs/workflowcall). The save locks the open attempt of
// the run, checks its claim number and writes the rows in one statement; every move that takes the right to save
// away writes that attempt row too, so the two cannot pass each other.

// The states of a journal row.
const (
	StepStateRunning   = "running"
	StepStateWaiting   = "waiting"
	StepStateCompleted = "completed"
	StepStateFailed    = "failed"
)

// WorkflowSaveVerdict says what became of one save.
type WorkflowSaveVerdict string

// The verdicts. A save that is not WorkflowSaved wrote nothing.
const (
	WorkflowSaved WorkflowSaveVerdict = "saved"
	// WorkflowClaimLost means another claim holds the run, or the attempt was not the one of the claim.
	WorkflowClaimLost WorkflowSaveVerdict = "claim_lost"
	// WorkflowRunEnded means the run is over or gone.
	WorkflowRunEnded WorkflowSaveVerdict = "run_ended"
	// WorkflowCodeChanged means the journal has rows that the code of the call did not meet.
	WorkflowCodeChanged WorkflowSaveVerdict = "code_changed"
	// WorkflowTooManySteps means the rows would pass the limit of the journal.
	WorkflowTooManySteps WorkflowSaveVerdict = "too_many_steps"
)

// WorkflowSave is one save of a call. Its steps are saved together or not at all.
type WorkflowSave struct {
	RunID, ProjectID string
	// EnvironmentID is the environment the caller is bound to, or empty for every environment of the project.
	EnvironmentID string
	// Attempt is the attempt of the call, or 0 for the one open attempt of the claim, as a worker's save names
	// none.
	Attempt int
	Claim   int64
	// WorkerID and AssignmentID name the task of a worker that sends the save on its stream. Both are empty
	// over HTTP, where the run token is the proof.
	WorkerID, AssignmentID string
	// Met is the number of journal rows the code met before its first save, or -1 in a later save.
	Met int
	// MaxSteps is the most rows the journal of the run may hold.
	MaxSteps int
	Steps    []WorkflowStepWrite
}

// WorkflowStepWrite is one row a save asks for. Result, ResultRef and Error are valid JSON or nil.
type WorkflowStepWrite struct {
	Key     uuid.UUID
	Branch  string
	Name    string
	Counter int
	Type    string
	// State is completed, failed or waiting, or running for a failed try that has tries left.
	State   string
	Attempt int
	Took    time.Duration
	// NextTry is when the next try of a running step may start, counted from the save.
	NextTry   time.Duration
	Result    json.RawMessage
	ResultRef json.RawMessage
	Error     json.RawMessage
	DecidedBy string
}

// WorkflowSaveAnswer answers one WorkflowSave.
type WorkflowSaveAnswer struct {
	Verdict WorkflowSaveVerdict
	// Steps has one row for each step of the save, in its order, when Verdict is WorkflowSaved.
	Steps []WorkflowSavedStep
	// Pause says a person asked to pause the run.
	Pause bool
	// WaitsResolved is the number of the last wait of the run that resolved.
	WaitsResolved int
}

// WorkflowSavedStep is a row of the journal as it is after a save. A row that was there before (Fresh false)
// holds its saved result; a fresh one holds none, because it is what the caller sent.
type WorkflowSavedStep struct {
	Fresh      bool
	State      string
	Attempt    int
	RetryIn    time.Duration
	Result     json.RawMessage
	ResultRef  json.RawMessage
	Error      json.RawMessage
	DecidedBy  string
	TimedOut   bool
	ChildRunID string
}

// workflowSaveSQL saves the steps of many calls at once. It locks the open attempts in run id order, the order
// every writer of several takes them in (specs/lockorder), and inserts the rows in key order. A save whose attempt
// is not open under its claim number, in its project and environment, and for a worker the task of that worker,
// gets no row back and writes nothing.
//
// A row already in the journal is kept, so its first save wins and a repeat gets it back. Only the next try of a
// step that failed with tries left changes the row, and only to a state a try ends in: a running step never
// becomes waiting (design.md section 2, domain.TransitionStep). The first save of a call carries met, the rows the
// code of the call walked; the journal must hold exactly that many rows that other claims first saved, so the
// retry of a row by this claim, saved and then sent again, is not a change of code (specs/workflowall-tools,
// MetFix).
//
// Each save is judged by workflow_journal_counts once its attempt is held, in a snapshot taken after the lock
// (specs/groupcommit, rule 3), and against the new rows of the saves of its run before it in the round, so that
// saves of one run that share a statement together stay within max_steps (rule 7). A save refused as over the
// limit still counts for those after it: a refusal too many, never a row too many.
const workflowSaveSQL = `
WITH saves AS MATERIALIZED (
	SELECT * FROM unnest($1::int[], $2::uuid[], $3::uuid[], $4::text[], $5::int[], $6::bigint[], $7::int[], $8::int[],
		$9::text[], $10::text[])
		AS q(save, run_id, project_id, environment_id, run_attempt, claim, met, max_steps, worker_id, assignment_id)
),
asked AS MATERIALIZED (
	SELECT * FROM unnest($11::int[], $12::uuid[], $13::text[], $14::text[], $15::int[], $16::text[], $17::text[],
		$18::int[], $19::bigint[], $20::bigint[], $21::text[], $22::text[], $23::text[], $24::text[]) WITH ORDINALITY
		AS k(save, step_key, branch, name, counter, kind, state, step_attempt, took_ms, next_try_ms, result, result_ref,
			error, decided_by, ord)
),
held AS MATERIALIZED (
	SELECT q.save, q.run_id, a.id AS attempt_id, a.heartbeat_at, a.lease_duration,
		COALESCE(a.pause_requested, false) AS pause_requested, COALESCE(a.waits_resolved, 0) AS waits_resolved,
		COALESCE(a.saved_steps, false) AS saved_steps
	FROM saves q
	JOIN run_attempts a ON a.run_id = q.run_id AND (q.run_attempt = 0 OR a.attempt_number = q.run_attempt)
	WHERE a.project_id = q.project_id AND a.claim_generation = q.claim AND a.outcome IS NULL
	  AND (q.environment_id = '' OR a.environment_id = NULLIF(q.environment_id, '')::uuid)
	  AND (q.assignment_id = '' OR EXISTS (
		SELECT 1 FROM worker_tasks t
		WHERE t.id = NULLIF(q.assignment_id, '')::uuid AND t.run_id = q.run_id AND t.project_id = q.project_id
		  AND t.worker_id = q.worker_id))
	ORDER BY a.run_id
	FOR NO KEY UPDATE OF a
),
counted AS MATERIALIZED (
	SELECT h.save, h.attempt_id, q.run_id, q.max_steps, n.total, n.fresh,
		q.met >= 0 AND q.met <> n.others AS code_changed
	FROM held h
	JOIN saves q ON q.save = h.save
	CROSS JOIN LATERAL workflow_journal_counts(q.run_id, q.claim, q.met >= 0, q.max_steps + 1,
		ARRAY(SELECT k.step_key FROM asked k WHERE k.save = q.save)) n
),
judged AS MATERIALIZED (
	SELECT c.save, c.attempt_id,
		CASE
			WHEN c.code_changed THEN 'code_changed'
			WHEN c.fresh > 0 AND c.total + c.earlier + c.fresh > c.max_steps THEN 'too_many_steps'
			ELSE 'saved'
		END AS verdict,
		c.fresh
	FROM (
		SELECT c.*, COALESCE(sum(c.fresh) FILTER (WHERE NOT c.code_changed) OVER (
			PARTITION BY c.run_id ORDER BY c.save ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS earlier
		FROM counted c
	) c
),
beat AS (
	UPDATE run_attempts a SET
		heartbeat_at = CASE WHEN g.heartbeat_at < now() - g.lease_duration / 3 THEN now() ELSE a.heartbeat_at END,
		saved_steps = a.saved_steps OR g.fresh
	FROM (
		SELECT h.attempt_id, min(h.heartbeat_at) AS heartbeat_at, min(h.lease_duration) AS lease_duration,
			bool_and(h.saved_steps) AS saved_steps, bool_or(j.fresh > 0) AS fresh
		FROM held h JOIN judged j ON j.save = h.save AND j.verdict = 'saved'
		GROUP BY h.attempt_id
	) g
	WHERE a.id = g.attempt_id
	  AND (g.heartbeat_at < now() - g.lease_duration / 3 OR (g.fresh AND NOT g.saved_steps))
),
written AS (
	INSERT INTO workflow_run_steps AS s (run_id, step_key, project_id, counter, attempt, saved_claim, started_at,
		first_failed_at, next_try_at, defer_order, result_size, branch, name, kind, state, decided_by, error, result_ref,
		result, first_claim)
	SELECT q.run_id, k.step_key, q.project_id, k.counter, k.step_attempt, q.claim,
		now() - make_interval(secs => k.took_ms / 1000.0),
		CASE WHEN k.state IN ('running', 'failed') THEN now() END,
		CASE WHEN k.state = 'running' THEN now() + make_interval(secs => k.next_try_ms / 1000.0) END,
		CASE WHEN k.kind = 'defer' THEN (
			SELECT count(*) FROM workflow_run_steps d WHERE d.run_id = q.run_id AND d.kind = 'defer'
		) + row_number() OVER (PARTITION BY q.run_id, k.kind = 'defer' ORDER BY k.save, k.ord) END,
		COALESCE(octet_length(k.result), 0), k.branch, k.name, k.kind, ` + workflowWaitStateSQL + `, NULLIF(k.decided_by, ''),
		` + workflowWaitErrorSQL + `, k.result_ref::json, k.result::json, q.claim
	FROM asked k
	JOIN saves q ON q.save = k.save
	JOIN judged j ON j.save = k.save AND j.verdict = 'saved'
	ORDER BY q.run_id, k.step_key
	ON CONFLICT (run_id, step_key) DO UPDATE SET
		state = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.state ELSE s.state END,
		saved_claim = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.saved_claim ELSE s.saved_claim END,
		saved_at = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.saved_at ELSE s.saved_at END,
		next_try_at = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.next_try_at ELSE s.next_try_at END,
		result_size = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.result_size ELSE s.result_size END,
		error = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.error ELSE s.error END,
		result_ref = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.result_ref ELSE s.result_ref END,
		result = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.result ELSE s.result END,
		attempt = CASE WHEN ` + workflowNextTrySQL + ` THEN excluded.attempt ELSE s.attempt END
	RETURNING s.run_id, s.step_key, s.state, s.attempt, s.decided_by, s.timed_out, s.child_run_id,
		GREATEST(0, (extract(epoch FROM s.next_try_at - now()) * 1000)::bigint) AS retry_in_ms,
		old.attempt IS DISTINCT FROM new.attempt AS fresh,
		-- A fresh row comes back without what the client sent, except the error of a row written as failed:
		-- the statement may write a step failed that the client did not send so.
		CASE WHEN old.attempt IS NOT DISTINCT FROM new.attempt OR s.state = 'failed' THEN s.error::text END AS error,
		CASE WHEN old.attempt IS NOT DISTINCT FROM new.attempt THEN s.result_ref::text END AS result_ref,
		CASE WHEN old.attempt IS NOT DISTINCT FROM new.attempt THEN s.result::text END AS result
),` + workflowBranchCloseCTE + `
SELECT q.save, j.verdict, h.pause_requested, h.waits_resolved, k.ord,
	w.fresh, w.state, w.attempt, w.retry_in_ms, w.decided_by, w.timed_out, w.child_run_id::text, w.error, w.result_ref, w.result
FROM saves q
JOIN held h ON h.save = q.save
JOIN judged j ON j.save = q.save
LEFT JOIN asked k ON k.save = q.save AND j.verdict = 'saved'
LEFT JOIN written w ON w.run_id = q.run_id AND w.step_key = k.step_key
ORDER BY q.save, k.ord`

// workflowNextTrySQL says a save is the next try of a running step: a later attempt, ended in a state a try ends
// in. Only then does the save change a row that is there; it never touches first_claim.
const workflowNextTrySQL = `s.state = 'running' AND excluded.attempt > s.attempt
		AND excluded.state IN ('running', 'completed', 'failed')`

// workflowRunEndedSQL tells a save that lost its claim from one whose run is over.
const workflowRunEndedSQL = `
SELECT id::text FROM runs r
WHERE r.id = ANY($1::uuid[]) AND r.kind = 'workflow' AND r.state IN ('scheduled', 'queued', 'running', 'waiting', 'paused')`

// SaveWorkflowSteps saves the steps of many calls in one statement for each round, and answers each save in
// order. Two saves of one step in the same statement would make it fail, so a save that repeats a step of an
// earlier one goes into the next round. An error is that of a statement and says nothing about a save: its rows
// may be in the journal, and the caller sends the save again.
func (q *Queries) SaveWorkflowSteps(ctx context.Context, saves []WorkflowSave) ([]WorkflowSaveAnswer, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SaveWorkflowSteps")
	defer span.End()
	// A group holds the saves of many projects. Each save names its own project, which the statement checks.
	ctx = PlatformContext(ctx, PlatformExecutor)

	answers := make([]WorkflowSaveAnswer, len(saves))
	for _, round := range workflowSaveRounds(saves) {
		if err := q.saveWorkflowRound(ctx, saves, round, answers); err != nil {
			return nil, err
		}
	}
	if err := q.nameRefusedSaves(ctx, saves, answers); err != nil {
		return nil, err
	}
	return answers, nil
}

// workflowSaveRounds splits the saves, by index, into rounds in which no step occurs twice. Most groups are one
// round: only a save sent again while its first send is in the group repeats a step.
func workflowSaveRounds(saves []WorkflowSave) [][]int {
	rounds := make([][]int, 0, 1)
	seen := make([]map[workflowStepOf]bool, 0, 1)
	for i := range saves {
		save := &saves[i]
		blockedBy, marks := workflowRoundMarks(save)
		stepKey := func(s *WorkflowStepWrite) workflowStepOf { return workflowStepOf{save.RunID, s.Key} }
		r := slices.IndexFunc(seen, func(taken map[workflowStepOf]bool) bool {
			return !workflowStepsClash(taken, save, stepKey) && !taken[workflowStepOf{save.RunID, blockedBy}]
		})
		if r < 0 {
			r = len(rounds)
			rounds = append(rounds, []int{i})
			seen = append(seen, make(map[workflowStepOf]bool, len(save.Steps)))
		} else {
			rounds[r] = append(rounds[r], i)
		}
		for k := range save.Steps {
			seen[r][stepKey(&save.Steps[k])] = true
		}
		for _, m := range marks {
			seen[r][workflowStepOf{save.RunID, m}] = true
		}
	}
	return rounds
}

// workflowStepOf names a step of one run in workflowSaveRounds.
type workflowStepOf struct {
	run string
	key uuid.UUID
}

func workflowStepsClash[K comparable](taken map[K]bool, save *WorkflowSave, keyOf func(*WorkflowStepWrite) K) bool {
	for i := range save.Steps {
		if taken[keyOf(&save.Steps[i])] {
			return true
		}
	}
	return false
}

// workflowSaveColumns are the arrays of one round, in the order of workflowSaveSQL.
type workflowSaveColumns struct {
	save, attempt, met, maxSteps                                 []int32
	run, project                                                 []uuid.UUID
	environment, worker, assignment                              []string
	claim                                                        []int64
	stepSave, counter, stepAttempt                               []int32
	key                                                          []uuid.UUID
	branch, name, kind, state, result, ref, errorJSON, decidedBy []*string
	took, nextTry                                                []int64
}

func (c *workflowSaveColumns) addSave(index int, s *WorkflowSave) error {
	run, err := uuid.Parse(s.RunID)
	if err != nil {
		return fmt.Errorf("run id: %w", err)
	}
	project, err := uuid.Parse(s.ProjectID)
	if err != nil {
		return fmt.Errorf("project id: %w", err)
	}
	if s.AssignmentID != "" {
		if _, err := uuid.Parse(s.AssignmentID); err != nil {
			return fmt.Errorf("assignment id: %w", err)
		}
	}
	c.save = append(c.save, int32(index)) //nolint:gosec // At most one group of saves.
	c.run, c.project = append(c.run, run), append(c.project, project)
	c.environment = append(c.environment, s.EnvironmentID)
	c.attempt = append(c.attempt, int32(s.Attempt)) //nolint:gosec // Attempts are small.
	c.claim = append(c.claim, s.Claim)
	c.met = append(c.met, int32(max(s.Met, -1)))       //nolint:gosec // Bounded by the steps of a run.
	c.maxSteps = append(c.maxSteps, int32(s.MaxSteps)) //nolint:gosec // A project setting.
	c.worker, c.assignment = append(c.worker, s.WorkerID), append(c.assignment, s.AssignmentID)
	for i := range s.Steps {
		step := &s.Steps[i]
		c.stepSave = append(c.stepSave, int32(index)) //nolint:gosec // As above.
		c.key = append(c.key, step.Key)
		c.branch, c.name, c.kind, c.state = append(c.branch, &step.Branch), append(c.name, &step.Name),
			append(c.kind, &step.Type), append(c.state, &step.State)
		c.counter = append(c.counter, int32(step.Counter))         //nolint:gosec // Checked before the save.
		c.stepAttempt = append(c.stepAttempt, int32(step.Attempt)) //nolint:gosec // Checked before the save.
		c.took, c.nextTry = append(c.took, step.Took.Milliseconds()), append(c.nextTry, step.NextTry.Milliseconds())
		c.result, c.ref, c.errorJSON = append(c.result, jsonText(step.Result)), append(c.ref, jsonText(step.ResultRef)),
			append(c.errorJSON, jsonText(step.Error))
		c.decidedBy = append(c.decidedBy, &step.DecidedBy)
	}
	return nil
}

func jsonText(raw json.RawMessage) *string {
	if raw == nil {
		return nil
	}
	text := string(raw)
	return &text
}

func (q *Queries) saveWorkflowRound(ctx context.Context, saves []WorkflowSave, round []int, answers []WorkflowSaveAnswer) error {
	var c workflowSaveColumns
	// The ordinal of the first step of each save: WITH ORDINALITY counts the steps of the round from 1.
	first := make(map[int]int, len(round))
	next := 1
	for _, i := range round {
		first[i] = next
		next += len(saves[i].Steps)
		if err := c.addSave(i, &saves[i]); err != nil {
			return fmt.Errorf("save workflow steps: %w", err)
		}
		// A save gets no row back unless its attempt is held; until then it lost its claim.
		answers[i] = WorkflowSaveAnswer{Verdict: WorkflowClaimLost}
	}
	rows, err := q.db.Query(ctx, workflowSaveSQL,
		c.save, c.run, c.project, c.environment, c.attempt, c.claim, c.met, c.maxSteps, c.worker, c.assignment,
		c.stepSave, c.key, c.branch, c.name, c.counter, c.kind, c.state, c.stepAttempt, c.took, c.nextTry,
		c.result, c.ref, c.errorJSON, c.decidedBy)
	if err != nil {
		return fmt.Errorf("save workflow steps: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanWorkflowSaveRow(rows, saves, first, answers); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("save workflow steps: %w", err)
	}
	return nil
}

func scanWorkflowSaveRow(rows pgx.Rows, saves []WorkflowSave, first map[int]int, answers []WorkflowSaveAnswer) error {
	var (
		save, waits                    int32
		verdict                        string
		pause                          bool
		ord                            *int64
		fresh, timedOut                *bool
		state, decidedBy, child        *string
		attempt                        *int32
		retryIn                        *int64
		errorText, refText, resultText *string
	)
	if err := rows.Scan(&save, &verdict, &pause, &waits, &ord, &fresh, &state, &attempt, &retryIn, &decidedBy, &timedOut,
		&child, &errorText, &refText, &resultText); err != nil {
		return fmt.Errorf("save workflow steps: %w", err)
	}
	if int(save) < 0 || int(save) >= len(answers) {
		return fmt.Errorf("save workflow steps: answer of save %d, which was not sent", save)
	}
	answer := &answers[save]
	answer.Verdict, answer.Pause, answer.WaitsResolved = WorkflowSaveVerdict(verdict), pause, int(waits)
	if answer.Verdict != WorkflowSaved || ord == nil {
		return nil
	}
	if answer.Steps == nil {
		answer.Steps = make([]WorkflowSavedStep, len(saves[save].Steps))
	}
	at := int(*ord) - first[int(save)]
	if at < 0 || at >= len(answer.Steps) || state == nil {
		// A step without a row back would leave the caller with no row to go on with.
		return fmt.Errorf("save workflow steps: save %d has no row for step %d", save, *ord)
	}
	answer.Steps[at] = WorkflowSavedStep{
		Fresh: deref(fresh), State: *state, Attempt: int(deref(attempt)),
		RetryIn: time.Duration(deref(retryIn)) * time.Millisecond, DecidedBy: deref(decidedBy), TimedOut: deref(timedOut),
		ChildRunID: deref(child), Result: rawOf(resultText), ResultRef: rawOf(refText), Error: rawOf(errorText),
	}
	return nil
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

func rawOf(text *string) json.RawMessage {
	if text == nil {
		return nil
	}
	return json.RawMessage(*text)
}

// nameRefusedSaves tells a save that lost its claim from one whose run is over. It reads only when a save
// was refused.
func (q *Queries) nameRefusedSaves(ctx context.Context, saves []WorkflowSave, answers []WorkflowSaveAnswer) error {
	var refused []string
	for i := range answers {
		if answers[i].Verdict == WorkflowClaimLost {
			refused = append(refused, saves[i].RunID)
		}
	}
	if len(refused) == 0 {
		return nil
	}
	rows, err := q.db.Query(ctx, workflowRunEndedSQL, refused)
	if err != nil {
		return fmt.Errorf("read refused workflow runs: %w", err)
	}
	open, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("read refused workflow runs: %w", err)
	}
	isOpen := make(map[string]bool, len(open))
	for _, id := range open {
		isOpen[id] = true
	}
	for i := range answers {
		if answers[i].Verdict == WorkflowClaimLost && !isOpen[saves[i].RunID] {
			answers[i].Verdict = WorkflowRunEnded
		}
	}
	return nil
}

// ErrBadJournalCursor means a page of a journal was asked for after a key that is no key.
var ErrBadJournalCursor = errors.New("journal cursor is not a step key")

// JournalRow is one row of a step journal as a call reads it.
type JournalRow struct {
	Key        uuid.UUID
	Branch     string
	Name       string
	Counter    int
	Type       string
	State      string
	Attempt    int
	RetryIn    time.Duration
	Order      int
	DecidedBy  string
	TimedOut   bool
	ChildRunID string
	// ResolvedSeq is the number of the wait of the row among those of its run that resolved, or 0.
	ResolvedSeq int
	Result      json.RawMessage
	ResultRef   json.RawMessage
	Error       json.RawMessage
}

// JournalPage is one page of a journal.
type JournalPage struct {
	Rows []JournalRow
	// Total is the number of rows after the cursor of the page, those of the page included.
	Total int
	// Next is the key after which the next page starts, or nil on the last page.
	Next *uuid.UUID
}

const journalRowColumns = `step_key, branch, name, counter, kind, state, attempt,
	GREATEST(0, (extract(epoch FROM next_try_at - now()) * 1000)::bigint), COALESCE(defer_order, 0),
	COALESCE(decided_by, ''), timed_out, COALESCE(child_run_id::text, ''), COALESCE(resolved_seq, 0),
	result::text, result_ref::text, error::text`

// workflowJournalPageSQL reads the rows of a run after a key, in key order, until the results pass a number of
// bytes. A page always has one row when there is one, and its last row may pass the limit. The size of a result
// is kept on its row, so the cut reads no result it does not return.
const workflowJournalPageSQL = `
SELECT ` + journalRowColumns + `, total
FROM (
	SELECT s.*, count(*) OVER () AS total,
		sum(s.result_size) OVER (ORDER BY s.step_key ROWS UNBOUNDED PRECEDING) - s.result_size AS before
	FROM workflow_run_steps s
	WHERE s.run_id = $1::uuid AND s.project_id = $2::uuid AND s.step_key > $3::uuid
) page
WHERE before < $4::bigint
ORDER BY step_key`

// ReadWorkflowJournal returns the page of the journal of a run of the scope that starts after the key after.
func (q *Queries) ReadWorkflowJournal(ctx context.Context, scope ProjectScope, runID string, after uuid.UUID, maxBytes int) (JournalPage, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadWorkflowJournal")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
	}
	rows, err := q.db.Query(ctx, workflowJournalPageSQL, runID, projectID, after, maxBytes)
	if err != nil {
		return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
	}
	defer rows.Close()
	var page JournalPage
	for rows.Next() {
		var total int64
		row, err := scanJournalRow(rows, &total)
		if err != nil {
			return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
		}
		page.Rows = append(page.Rows, row)
		page.Total = int(total)
	}
	if err := rows.Err(); err != nil {
		return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
	}
	if len(page.Rows) > 0 && len(page.Rows) < page.Total {
		last := page.Rows[len(page.Rows)-1].Key
		page.Next = &last
	}
	return page, nil
}

// workflowResolvedSQL reads the rows whose wait resolved after a number, in the order they resolved, until the
// results pass a number of bytes.
const workflowResolvedSQL = `
SELECT ` + journalRowColumns + `, total
FROM (
	SELECT s.*, count(*) OVER () AS total,
		sum(s.result_size) OVER (ORDER BY s.resolved_seq ROWS UNBOUNDED PRECEDING) - s.result_size AS before
	FROM workflow_run_steps s
	WHERE s.run_id = $1::uuid AND s.project_id = $2::uuid AND s.resolved_seq > $3::int
) page
WHERE before < $4::bigint
ORDER BY resolved_seq`

// ReadResolvedWorkflowSteps returns the rows of a run of the scope whose wait resolved after seen, and whether
// more of them were left out of the page.
func (q *Queries) ReadResolvedWorkflowSteps(ctx context.Context, scope ProjectScope, runID string, seen, maxBytes int) ([]JournalRow, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadResolvedWorkflowSteps")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, false, fmt.Errorf("read resolved workflow steps: %w", err)
	}
	rows, err := q.db.Query(ctx, workflowResolvedSQL, runID, projectID, seen, maxBytes)
	if err != nil {
		return nil, false, fmt.Errorf("read resolved workflow steps: %w", err)
	}
	defer rows.Close()
	var (
		out   []JournalRow
		total int64
	)
	for rows.Next() {
		row, err := scanJournalRow(rows, &total)
		if err != nil {
			return nil, false, fmt.Errorf("read resolved workflow steps: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("read resolved workflow steps: %w", err)
	}
	return out, len(out) < int(total), nil
}

func scanJournalRow(rows pgx.Rows, total *int64) (JournalRow, error) {
	var (
		row                            JournalRow
		counter, attempt, order, seq   int32
		retryIn                        int64
		resultText, refText, errorText *string
	)
	if err := rows.Scan(&row.Key, &row.Branch, &row.Name, &counter, &row.Type, &row.State, &attempt, &retryIn, &order,
		&row.DecidedBy, &row.TimedOut, &row.ChildRunID, &seq, &resultText, &refText, &errorText, total); err != nil {
		return JournalRow{}, err
	}
	row.Counter, row.Attempt, row.Order, row.ResolvedSeq = int(counter), int(attempt), int(order), int(seq)
	row.RetryIn = time.Duration(retryIn) * time.Millisecond
	row.Result, row.ResultRef, row.Error = rawOf(resultText), rawOf(refText), rawOf(errorText)
	return row, nil
}

// workflowPauseRequestSQL asks the call that holds a running workflow run to end, so the run can be paused once
// its step in flight is saved (specs/workflowcall, rule 4). The run is locked before its attempt, as every move
// locks them, and the flag is written on the attempt the next save of the call locks.
const workflowPauseRequestSQL = `
WITH held AS (
	SELECT r.id, r.attempt FROM runs r
	WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow' AND r.state = 'running'
	FOR NO KEY UPDATE
)
UPDATE run_attempts a SET pause_requested = true
FROM held h
WHERE a.run_id = h.id AND a.attempt_number = h.attempt AND a.outcome IS NULL
RETURNING a.run_id`

// RequestWorkflowPause marks the open attempt of a running workflow run of the scope as asked to pause. It
// reports false when the run is not running: such a run is moved to paused at once by its caller.
func (q *Queries) RequestWorkflowPause(ctx context.Context, scope ProjectScope, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RequestWorkflowPause")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("request workflow pause: %w", err)
	}
	var id uuid.UUID
	err = q.db.QueryRow(ctx, workflowPauseRequestSQL, runID, projectID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("request workflow pause: %w", err)
	}
	return true, nil
}

// WorkflowStepResolution is the end of the wait of one step.
type WorkflowStepResolution struct {
	Key       uuid.UUID
	State     string
	Result    json.RawMessage
	ResultRef json.RawMessage
	Error     json.RawMessage
	TimedOut  bool
}

// workflowResolveSQL ends the waits of steps of one run and counts them on the run's attempt, so the reply to the
// next save of a call tells it of them. It locks the attempt before the journal rows, as a save does, and a step
// that is no longer waiting is left as it is. A wait ends completed or failed, never running (design.md section 2).
const workflowResolveSQL = `
WITH asked AS (
	SELECT * FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bool[]) WITH ORDINALITY
		AS k(step_key, state, result, result_ref, error, timed_out, ord)
),
open AS MATERIALIZED (
	SELECT s.step_key FROM workflow_run_steps s JOIN asked k ON k.step_key = s.step_key
	WHERE s.run_id = $1::uuid AND s.state = 'waiting' AND k.state IN ('completed', 'failed')
),
counted AS (
	UPDATE run_attempts a SET waits_resolved = COALESCE(a.waits_resolved, 0) + (SELECT count(*) FROM open)
	FROM (
		SELECT id FROM run_attempts WHERE run_id = $1::uuid ORDER BY attempt_number DESC LIMIT 1 FOR NO KEY UPDATE
	) last
	WHERE a.id = last.id
	RETURNING a.waits_resolved - (SELECT count(*) FROM open) AS before
)
UPDATE workflow_run_steps s SET
	state = k.state, result = k.result::json, result_ref = k.result_ref::json, error = k.error::json,
	result_size = COALESCE(octet_length(k.result), 0), timed_out = k.timed_out,
	resolved_seq = (SELECT before FROM counted) + (SELECT count(*) FROM open o WHERE o.step_key <= s.step_key)
FROM asked k
WHERE s.run_id = $1::uuid AND s.step_key = k.step_key AND s.state = 'waiting' AND k.state IN ('completed', 'failed')
RETURNING s.step_key`

// ResolveWorkflowSteps ends the waits of steps of a run. It returns how many it ended. The caller holds the run
// locked and moves it in the same transaction.
func (q *Queries) ResolveWorkflowSteps(ctx context.Context, runID string, steps []WorkflowStepResolution) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResolveWorkflowSteps")
	defer span.End()

	keys := make([]uuid.UUID, len(steps))
	states := make([]string, len(steps))
	results, refs, errs := make([]*string, len(steps)), make([]*string, len(steps)), make([]*string, len(steps))
	timedOut := make([]bool, len(steps))
	for i, s := range steps {
		keys[i], states[i], timedOut[i] = s.Key, s.State, s.TimedOut
		results[i], refs[i], errs[i] = jsonText(s.Result), jsonText(s.ResultRef), jsonText(s.Error)
	}
	tag, err := q.db.Exec(ctx, workflowResolveSQL, runID, keys, states, results, refs, errs, timedOut)
	if err != nil {
		return 0, fmt.Errorf("resolve workflow steps: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
