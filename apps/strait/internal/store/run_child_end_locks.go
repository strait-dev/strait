package store

import (
	"regexp"

	"strait/internal/domain"
)

// A statement that ends a child some run awaits calls end_awaited_child, which takes the counter
// of the parent and then the parent's row. The statement already holds the child, as a row it
// moves, and the parent may be a row another statement moves in the same bulk move: that
// statement takes the parent first when the parent's id is lower, and waits for the child, so the
// two wait for each other. Locks taken in one global order cannot deadlock (specs/lockorder), so a
// statement that ends children takes, before it writes anything, the counters of the parents that
// await a child it ends, by run id. A parent also awaits a child of its own spawn, so counter
// before row is the order the spawn takes them in (specs/child-counter). A statement that moves
// one run holds nothing else, so that is all it needs: every statement that moves a child with its
// parent meets it at the counter. A set move also locks, in one id order, the rows it moves and
// those parents: another set move that holds the parent and a run this one holds would otherwise
// wait for it, as the function takes the parent last.
//
// The parents are those the statement's snapshot shows waiting for a child it moves: the same
// rows child_ended reads, with the same test of the wait (it keeps the parent out of the index
// choice: a parent may hold thousands of waits, and the child's own is found by its key), so a
// statement that calls the function has locked its parents' counters. A statement that ends no
// awaited child locks as it did before.
//
// The test of the wait is also what leaves out a run with no parent. Saying it of the run as well
// lets the planner read every child there is through idx_runs_parent to find the few named.

// runChildEndCounters returns the CTEs that take the counters. picked selects the ids of the runs
// the statement moves, as id, without locking them. A statement that writes names
// runChildEndCounterGate in a condition it evaluates once, before its first write, to take them
// first.
func runChildEndCounters(picked string) string {
	// run-kinds: job, workflow, agent, external. The ids are of the runs the statement moves.
	return `end_picked AS MATERIALIZED (
	` + picked + `
),
awaited AS (
	SELECT DISTINCT c.parent_run_id AS id
	FROM runs c
	WHERE c.id IN (SELECT id FROM end_picked)
	  AND c.state IN ` + runUnfinishedStates + `
	  AND EXISTS (
		SELECT 1 FROM event_triggers t
		WHERE t.job_run_id IS NOT NULL AND t.job_run_id IS NOT DISTINCT FROM c.parent_run_id AND t.status = 'waiting'
		  AND t.event_key = '` + domain.SpawnAwaitEventKeyPrefix + `' || c.id::text)
),
awaited_counters AS (
	SELECT w.run_id FROM run_child_waits w
	WHERE w.run_id IN (SELECT id FROM awaited)
	ORDER BY w.run_id
	FOR UPDATE
)`
}

// runChildEndCounterGate holds once the counters are taken. It names no column, so Postgres
// evaluates it before it reads the rows it guards.
const runChildEndCounterGate = `(SELECT count(*) FROM awaited_counters) >= 0`

// runChildEndLocks returns the CTEs that take the counters and then the rows of a set move; mode
// is the row lock the statement takes on them. The gate is runChildEndGate. A pipeline run awaits no
// spawned child, so none is locked here, as none is in end_awaited_child.
func runChildEndLocks(picked, mode string) string {
	return runChildEndCounters(picked) + `,
end_locks AS (
	SELECT r.id FROM runs r
	WHERE r.id IN (SELECT id FROM end_picked UNION SELECT id FROM awaited) AND r.kind <> 'pipeline'
	  AND EXISTS (SELECT 1 FROM awaited) AND ` + runChildEndCounterGate + `
	ORDER BY r.id
	` + mode + `
)`
}

// runChildEndGate holds once the locks of runChildEndLocks are taken.
const runChildEndGate = `(SELECT count(*) FROM end_locks) >= 0`

var runLockSuffix = regexp.MustCompile(`\s+FOR UPDATE( OF \w+)?\s*$`)

// runCandidatesUnlocked is the candidates query without its row lock, to read the ids it selects
// before they are locked. It panics when the query takes no such lock: a set move locks its
// candidates in id order, and that is what the statement builds on.
func runCandidatesUnlocked(candidates string) string {
	if !runLockSuffix.MatchString(candidates) {
		panic("store: the candidates of a set move end in FOR UPDATE: " + candidates)
	}
	return runLockSuffix.ReplaceAllString(candidates, "")
}

var runWhere = regexp.MustCompile(`\bWHERE\b`)

// runCandidatesGated is the candidates query with runChildEndGate as the first condition of its
// first WHERE, which is the main query's in every set move.
func runCandidatesGated(candidates string) string {
	at := runWhere.FindStringIndex(candidates)
	if at == nil {
		panic("store: the candidates of a set move have a WHERE: " + candidates)
	}
	return candidates[:at[1]] + " " + runChildEndGate + " AND" + candidates[at[1]:]
}

// endsUnfinishedRun reports whether a move into to can end a run, and with it a child that
// a parent awaits.
func endsUnfinishedRun(to domain.RunStateName) bool {
	switch to {
	case domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateRunning,
		domain.RunStateWaiting, domain.RunStatePaused:
		return false
	default:
		return true
	}
}
