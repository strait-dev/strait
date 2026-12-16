package store

import (
	"github.com/google/uuid"
)

// The branches of step.all, step.race and step.select (protocol.md, sections 4 and 7; specs/workflowselect,
// specs/workflowall, specs/workflowkeys).
//
// A group is decided by one journal row: a race row with the branch that ended first, an all row with the branch
// whose failure ended it under failFast, or a select row that Strait resolves with the wait that came first. The
// row is saved before customer code sees the outcome, and the first save wins, so every later call sees the same
// winner. Saving a race or a failed all closes the open waits under the branches that lost, in the statement that
// saves it: their journal rows fail, their wait rows close, and a closed invoke asks for the cancel of its child.
// A wait such a branch opens later is closed at once (workflow_branch_lost, migration 000106).

// WorkflowBranchCanceledError is the error a wait under a branch that lost is closed with.
const WorkflowBranchCanceledError = `{"type":"strait.branch_canceled","message":"another branch decided","retry":false}`

// workflowBranchCloseCTE is a part of workflowSaveSQL, after its written part: it closes the open waits under the
// branches that a freshly saved race or failed all decided against. A race keeps the branch that won; an all that
// failed keeps none, since its failed branch has ended. A row saved before (a repeat, or another winner that came
// first) closes nothing. The rows it reads were committed before the statement: a save that decides a group goes
// in a round with no other save of its run (workflowRoundMarks), so no wait of that run is written beside it.
//
// The wait rows of the failed steps close in the same statement, and a closed invoke writes the timer that
// cancels its child, as the close of the losers of a select does (closeSelectLosers): the child of a lost branch
// is canceled because its branch lost, not when the parent next resolves a wait. The child moves in a transaction
// of its own, which locks no parent (specs/workflowwait, CancelReachesChild). A start of the child holds the
// attempt this statement holds, so it either comes first and the cancel finds the child, or comes after and finds
// its wait closed.
const workflowBranchCloseCTE = `
closed AS (
	UPDATE workflow_run_steps s SET
		state = 'failed', error = '` + WorkflowBranchCanceledError + `'::json, next_try_at = NULL
	FROM (
		SELECT w.run_id, w.step_key, k.kind, k.decided_by,
			CASE WHEN k.branch = '' THEN '' ELSE k.branch || '/' END
				|| workflow_branch_escape(k.name) || ':' || k.counter || ':' AS prefix
		FROM written w
		JOIN saves q ON q.run_id = w.run_id
		JOIN asked k ON k.save = q.save AND k.step_key = w.step_key
		WHERE w.fresh AND (k.kind = 'race' OR (k.kind = 'all' AND w.state = 'failed'))
	) d
	WHERE s.run_id = d.run_id AND s.step_key <> d.step_key AND s.state = 'waiting'
	  AND starts_with(s.branch, d.prefix)
	  AND (d.kind = 'all'
		OR split_part(substr(s.branch, length(d.prefix) + 1), '/', 1) <> workflow_branch_escape(d.decided_by))
	RETURNING s.run_id, s.step_key
),
lost_waits AS (
	UPDATE workflow_run_waits w SET state = 'canceled', closed_at = now()
	FROM closed c
	WHERE w.run_id = c.run_id AND w.step_key = c.step_key AND w.state = 'open'
	RETURNING w.run_id, w.kind, w.project_id, w.environment_id
),
lost_children AS (
	INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
	SELECT DISTINCT ON (run_id) 'workflow_cancel_children', run_id::text, project_id, environment_id, now()
	FROM lost_waits WHERE kind = 'invoke' ORDER BY run_id
	ON CONFLICT (kind, subject_id) DO UPDATE SET fire_at = EXCLUDED.fire_at, attempts = 0, last_error = NULL
)`

// workflowWaitStateSQL and workflowWaitErrorSQL are the state and the error a row of workflowSaveSQL is written
// with: a wait under a branch that already lost is closed as it opens. Only a wait inside a branch reads the
// journal, one row for each group around it. workflow_branch_lost is VOLATILE (migration 000112), so it reads a
// snapshot taken after the save waited for the attempt, and sees a decision that committed during that wait.
const (
	workflowWaitStateSQL = `CASE WHEN k.state <> 'waiting' OR k.branch = '' THEN k.state
			WHEN workflow_branch_lost(q.run_id, k.branch) THEN 'failed' ELSE k.state END`
	workflowWaitErrorSQL = `CASE WHEN k.state <> 'waiting' OR k.branch = '' THEN k.error::json
			WHEN workflow_branch_lost(q.run_id, k.branch) THEN '` + WorkflowBranchCanceledError + `'::json
			ELSE k.error::json END`
)

// workflowStepDecides reports whether saving the step decides a group, and so closes waits of other branches.
func workflowStepDecides(step *WorkflowStepWrite) bool {
	return step.Type == "race" || (step.Type == "all" && step.State == StepStateFailed)
}

// The marks of workflowRoundMarks. A step key is the first half of a SHA-256, so it is neither.
var (
	workflowRoundAnySave  = uuid.Nil
	workflowRoundDecision = uuid.Max
)

// workflowRoundMarks keeps a save that decides a group out of a round with any other save of its run. The close
// of the losers' waits reads the journal as it was before the statement, so a wait that another save of the run
// opens in the same statement would stay open. It returns the mark of the run that must not be taken yet in a
// round, and the marks the save takes there.
func workflowRoundMarks(save *WorkflowSave) (blockedBy uuid.UUID, marks []uuid.UUID) {
	for i := range save.Steps {
		if workflowStepDecides(&save.Steps[i]) {
			return workflowRoundAnySave, []uuid.UUID{workflowRoundAnySave, workflowRoundDecision}
		}
	}
	return workflowRoundDecision, []uuid.UUID{workflowRoundAnySave}
}
