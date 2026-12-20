package store

import (
	"context"
	"strings"
	"time"

	"strait/internal/domain"
)

// Run writes. A change to a run's state is one statement that also writes the timeline row, the
// outbox row, the attempt row and the concurrency slot, so they commit or roll back together and
// cost one round trip. The statements are shared with internal/queue, which claims runs.
//
// The pieces are written around a CTE named moved whose rows are the runs rows after the change,
// plus from_state, the state before it (NULL for a new run). A move can queue the parent of a run
// it ends, so the effects a queued run needs read changed: moved and that parent. Callers still
// select from moved, which holds the runs they asked to move.

// RunNoLease is the lease of a move into running that no claim made. Such a run is stale by the
// age of its heartbeat alone.
const RunNoLease = "NULL::interval"

// runTimelineEffect writes the timeline event of each move that which, a condition on the moved run
// m, selects. A move counts against the run's timeline cap: the first 10,000 events are kept, the
// next one is replaced by a single timeline_truncated row and later ones are only counted. The move
// that ends a run is always kept and not counted, because a run ends once: a run that goes around,
// through retries, waits or a replay, is counted on its way back. A cancel keeps why it happened on
// its event. The level of a state change follows its outcome, so a log drain that filters out info
// still receives the runs that did not succeed.
func runTimelineEffect(which string) string {
	return `
run_counted AS (
	INSERT INTO run_timeline_counts AS c (run_id, events)
	SELECT m.id, 1 FROM changed m
	WHERE m.from_state IS DISTINCT FROM m.state AND m.state IN ` + runUnfinishedStates + ` AND ` + which + `
	ON CONFLICT (run_id) DO UPDATE SET
		events = LEAST(c.events + 1, 10001),
		dropped = c.dropped + (c.events >= 10000)::int
	RETURNING c.run_id, c.events, c.dropped
),
run_timeline AS (
	INSERT INTO run_events (run_id, type, level, message, data)
	SELECT m.id,
	       CASE WHEN n.events > 10000 THEN 'timeline_truncated' ELSE 'state_changed' END,
	       CASE WHEN n.events > 10000 THEN 'info'
	            WHEN m.state IN ('failed', 'timed_out', 'dead_letter') THEN 'error'
	            WHEN m.state = 'canceled' THEN 'warn'
	            ELSE 'info' END,
	       CASE WHEN n.events > 10000 THEN 'timeline is full; later events are dropped'
	            ELSE 'run moved to ' || m.state END,
	       jsonb_build_object('from', m.from_state, 'to', m.state, 'attempt', m.attempt,
	                          'failure_reason', m.failure_reason)
	       || CASE WHEN m.next_retry_at IS NULL THEN '{}'::jsonb
	               ELSE jsonb_build_object('next_retry_at', m.next_retry_at) END
	       || CASE WHEN m.state = 'canceled' AND m.error IS NOT NULL
	               THEN jsonb_build_object('reason', m.error) ELSE '{}'::jsonb END
	FROM changed m
	LEFT JOIN run_counted n ON n.run_id = m.id
	WHERE m.from_state IS DISTINCT FROM m.state AND ` + which + `
	  AND (n.run_id IS NULL OR n.events <= 10000 OR n.dropped = 1)
)`
}

// Outbox rows hold ids, states and times only: inputs, outputs, errors, tags and metadata stay on
// the run, all but its trace context. The insert has no RETURNING and no conflict target, which row level security on the
// outbox requires.
const runMovedOutboxEffect = `
run_outbox AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
	SELECT m.project_id, m.environment_id, 'run.state_changed', 'run', m.id::text,
	       m.metadata->>'` + domain.RunMetadataTraceParent + `',
	       jsonb_build_object(
	           'run_id', m.id, 'kind', m.kind, 'job_id', m.definition_id, 'project_id', m.project_id,
	           'state', m.state, 'from_state', m.from_state, 'attempt', m.attempt, 'execution_mode', m.dispatch_mode,
	           'created_at', m.created_at, 'scheduled_at', m.scheduled_at, 'started_at', m.started_at,
	           'finished_at', m.finished_at, 'failure_reason', m.failure_reason)
	FROM changed m
	WHERE m.from_state IS DISTINCT FROM m.state
)`

// runSlotReleaseEffect returns the runs whose slot it freed. A slot that another statement deleted
// first is not among them, although this statement's snapshot still shows it (runLateClaimEffect).
const runSlotReleaseEffect = `
run_slot_release AS (
	DELETE FROM run_slots s USING changed m
	WHERE s.run_id = m.id AND m.state <> 'running'
	RETURNING s.run_id
)`

// A run that leaves running ends its open attempt, except into waiting or paused, which suspend
// the attempt: the same attempt continues when the run runs again. A suspended attempt takes the
// new claim number of its run, so a step save of the claim that held it is refused from then on:
// the save locks this row and checks its claim number (specs/workflowcall, rule 1). A run handed back to the queue
// on the same attempt, or snoozed (waiting with a wake time), made no call, so that attempt ends
// canceled and does not count as a start.
//
// The update joins run_closing, which is materialized, and never changed. A heartbeat rewrites an
// attempt row at any moment, and when one lands after the statement's snapshot, Postgres checks the
// new row again against the row it was joined to. It cannot find that row again in changed, a union
// that is inlined into the join, and leaves the attempt open without an error. Any later update or
// delete of rows that others rewrite must read the moved runs the same way, or from moved itself.
const runAttemptCloseEffect = `
run_closing AS MATERIALIZED (
	SELECT m.id, m.error, m.attempt, m.ready_generation,
	       m.state = 'queued' AND m.from_state = 'running' AS requeued,
	       CASE
	           WHEN m.state = 'completed' THEN 'succeeded'
	           WHEN m.state = 'timed_out' THEN 'timed_out'
	           WHEN m.state IN ('canceled', 'expired') THEN 'canceled'
	           WHEN m.state IN ('failed', 'dead_letter') THEN 'failed'
	           WHEN m.state = 'queued' AND m.from_state = 'running' THEN 'failed'
	           WHEN m.state = 'waiting' AND m.from_state = 'running' AND m.next_retry_at IS NOT NULL THEN 'canceled'
	       END AS outcome
	FROM changed m
	WHERE m.state <> 'running'
),
run_attempt_close AS (
	UPDATE run_attempts a SET
		outcome = CASE WHEN o.requeued AND a.attempt_number = o.attempt THEN 'canceled' ELSE o.outcome END,
		finished_at = CASE WHEN o.outcome IS NOT NULL THEN clock_timestamp() END,
		duration_ms = CASE WHEN o.outcome IS NOT NULL
		                   THEN (extract(epoch FROM clock_timestamp() - a.started_at) * 1000)::bigint END,
		error = CASE WHEN o.outcome IN ('failed', 'timed_out') THEN o.error END,
		claim_generation = CASE WHEN o.outcome IS NULL THEN o.ready_generation ELSE a.claim_generation END
	FROM run_closing o
	WHERE a.run_id = o.id AND a.outcome IS NULL
	RETURNING a.run_id, a.target
)`

// A slot has no lease of its own: it lives as long as its run is running, and a lost claim frees
// it when the reaper moves the run.
const runSlotTakeEffect = `
run_slot_take AS (
	INSERT INTO run_slots (run_id, project_id, environment_id, definition_id, concurrency_key, queue_name)
	SELECT m.id, m.project_id, m.environment_id, m.definition_id, m.concurrency_key, m.queue_name
	FROM moved m
	WHERE m.state = 'running' AND m.definition_id IS NOT NULL
	ON CONFLICT (run_id) DO NOTHING
)`

// runAttemptOpenEffect opens the attempt of the claim, or reopens the one the claim continues. A
// new attempt starts when its run says it did, which is how runChargeEffect knows the attempt the
// current claim opened from one it continues.
func runAttemptOpenEffect(lease, heartbeat string) string {
	return `
run_attempt_open AS (
	INSERT INTO run_attempts (run_id, project_id, environment_id, attempt_number, claim_generation, lease_duration, heartbeat_at, started_at)
	SELECT m.id, m.project_id, m.environment_id, m.attempt, m.ready_generation, ` + lease + `, ` + heartbeat + `, COALESCE(m.started_at, now())
	FROM moved m
	WHERE m.state = 'running'
	ON CONFLICT (run_id, attempt_number) DO UPDATE SET
		claim_generation = EXCLUDED.claim_generation,
		lease_duration = EXCLUDED.lease_duration,
		heartbeat_at = EXCLUDED.heartbeat_at,
		started_at = CASE WHEN run_attempts.outcome IS NULL THEN run_attempts.started_at
		                  ELSE EXCLUDED.started_at END,
		outcome = NULL, finished_at = NULL, duration_ms = NULL, error = NULL, http_status = NULL,
		pause_requested = false
)`
}

// runWaitCloseEffect closes the event waits a move ends, so a later event finds no one waiting
// and the reaper cannot time out a run that moved on. A finished run waits for nothing. A run
// that is queued again has stopped waiting for the children it spawned. It reads moved, not
// changed: end_awaited_child closes the waits of a parent it queues, and a statement cannot update
// a row that a function it called has already updated.
//
// Which moves can close a wait is decided before run_waits is read, from the move alone: a
// run that holds thousands of waits must not make every move of it, or a plan that guessed too
// many waits per run, read them. A run that is queued again has waits for children to close only
// while its counter says it is waiting for some.
//
// The run id is joined as BETWEEN m.id AND m.id, which means the same as equality but cannot be a
// hash join, and is estimated from the histogram. As an equality it is estimated from how many
// waits the average run holds, which a run holding most of the table makes huge: the planner then
// read the whole table to close the wait of one run.
const runWaitCloseEffect = `
run_wait_close AS (
	UPDATE run_waits t
	SET status = 'canceled',
	    error = CASE WHEN m.state = 'queued' THEN 'job run resumed' ELSE 'job run ' || m.state END
	FROM (
		SELECT e.id, e.state FROM moved e
		WHERE e.state NOT IN ` + runUnfinishedStates + `
		   OR (e.state = 'queued' AND EXISTS (
				SELECT 1 FROM run_child_waits c WHERE c.run_id = e.id AND c.remaining_children > 0))
	) m
	WHERE t.job_run_id BETWEEN m.id AND m.id AND t.status = 'waiting'
	  AND (m.state <> 'queued' OR starts_with(t.event_key, '` + domain.SpawnAwaitEventKeyPrefix + `'))
)`

// The end of a child closes the wait its parent opened for it, and the end that closes the last
// one queues the parent, unless the parent also waits for an event. A child nobody awaits has no
// wait. The writes are in end_awaited_child: as CTEs they cost every run move the setup of an
// update on runs and on run_waits, whether or not it ends a child.
//
// The function is called in parent id order, so that two statements that end children of the same
// parents lock them in the same order. A parent this statement moves is left to its own move.
const runChildEndEffect = `
child_ended AS (
	SELECT m.parent_run_id AS run_id, '` + domain.SpawnAwaitEventKeyPrefix + `' || m.id::text AS event_key
	FROM moved m
	WHERE m.parent_run_id IS NOT NULL
	  AND m.from_state IN ` + runUnfinishedStates + ` AND m.state NOT IN ` + runUnfinishedStates + `
	  AND m.parent_run_id NOT IN (SELECT id FROM moved)
	  AND EXISTS (
		SELECT 1 FROM run_waits t
		WHERE t.job_run_id IS NOT DISTINCT FROM m.parent_run_id AND t.status = 'waiting'
		  AND t.event_key = '` + domain.SpawnAwaitEventKeyPrefix + `' || m.id::text)
),
resumed AS MATERIALIZED (
	SELECT 'waiting'::text AS from_state, p.*
	FROM (SELECT run_id, event_key FROM child_ended ORDER BY run_id) e
	CROSS JOIN LATERAL end_awaited_child(e.run_id, e.event_key) p
),
changed AS NOT MATERIALIZED (
	SELECT * FROM moved
	UNION ALL
	SELECT * FROM resumed
)`

// runChildStartEffect counts a new run into the total of the run that spawned it or that it
// continues, which is what max_child_runs bounds.
const runChildStartEffect = `
run_child_started AS (
	INSERT INTO run_child_waits AS c (run_id, started_children)
	SELECT link.run_id, count(*)
	FROM moved m
	CROSS JOIN LATERAL (VALUES (m.parent_run_id), (m.continued_from_run_id)) AS link (run_id)
	WHERE link.run_id IS NOT NULL
	GROUP BY link.run_id
	ORDER BY link.run_id
	ON CONFLICT (run_id) DO UPDATE SET
		started_children = c.started_children + EXCLUDED.started_children
)`

// StepAdvanceGrace is how long after a pipeline step's job run ends its step_advance timer comes
// due. The process that ended the run moves the step itself a moment after the commit and takes
// the timer away with that move; the timer is for a process killed in between.
const StepAdvanceGrace = "5 seconds"

// runStepAdvanceEffect gives the step of a pipeline job run that ended a step_advance timer, in
// the statement that ends the run. A step already past its dead letter is left to the replay.
const runStepAdvanceEffect = `
run_step_advance AS (
	INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
	SELECT 'step_advance', m.pipeline_step_run_id::text, m.project_id, m.environment_id, now() + interval '` + StepAdvanceGrace + `'
	FROM changed m
	WHERE m.pipeline_step_run_id IS NOT NULL
	  AND m.from_state IN ` + runUnfinishedStates + ` AND m.state NOT IN ` + runUnfinishedStates + `
	  AND NOT EXISTS (
		SELECT 1 FROM pipeline_dead_letters d
		WHERE d.kind = 'step_advance' AND d.subject_id = m.pipeline_step_run_id::text)
	ON CONFLICT (kind, subject_id) DO NOTHING
)`

// RunMoveEffects returns the CTEs that follow moved when moved holds state changes. lease is a
// SQL interval expression for the lease of a run that moves into running, or RunNoLease.
func RunMoveEffects(lease string) string { return runMoveEffects(lease, true) }

// runMoveEffects is RunMoveEffects for a statement that may or may not move a run into running.
// With intoRunning false the slot and the attempt a run takes when it starts running are not
// written, which a statement that moves no run into running knows without asking the database.
func runMoveEffects(lease string, intoRunning bool) string {
	effects := []string{
		runChildEndEffect,
		runTimelineEffect("true"),
		runMovedOutboxEffect,
		runSlotReleaseEffect,
	}
	if intoRunning {
		effects = append(effects, runSlotTakeEffect)
	}
	effects = append(effects, runAttemptCloseEffect)
	if intoRunning {
		effects = append(effects, runAttemptOpenEffect(lease, "now()"))
	}
	effects = append(effects, runWaitCloseEffect, runStepAdvanceEffect, runWorkflowWaitEffect)
	return "," + strings.Join(effects, ",")
}

// RunClaimEffects is RunMoveEffects for moved rows that a claim took from queued into running,
// and for nothing else. A statement is a round trip, and every CTE in it costs the statement the
// setup of its table, and the triggers of that table fire once for the statement whether or not
// the CTE wrote a row. The effects a move into running cannot trigger are left out: it ends no
// child, releases no slot, closes no attempt or event wait and times nothing, because
// each of those is guarded by a state the run has just left or has not reached.
//
// The timeline of a run says when it was claimed only in debug mode. The attempt the claim opens
// says the same of every run, and the event cost each claim two more rows.
func RunClaimEffects(lease string) string {
	return "," + strings.Join([]string{
		"changed AS NOT MATERIALIZED (SELECT * FROM moved)",
		runTimelineEffect("m.debug_mode"),
		runMovedOutboxEffect,
		runSlotTakeEffect,
		runAttemptOpenEffect(lease, "now()"),
	}, ",")
}

// RunHeartbeatColumn is the last heartbeat of the current attempt of runs alias r.
func RunHeartbeatColumn(r string) string {
	return "(SELECT hb.heartbeat_at FROM run_attempts hb WHERE hb.run_id = " + r +
		".id AND hb.attempt_number = " + r + ".attempt)"
}

// RunNeverStarted is the condition that runs alias r has not started yet: it is on its first
// attempt, and no claim of it got as far as a call.
func RunNeverStarted(r string) string {
	return "(" + r + ".attempt = 1 AND NOT EXISTS (SELECT 1 FROM run_attempts ra WHERE ra.run_id = " + r +
		".id AND ra.outcome IS DISTINCT FROM 'canceled'))"
}

// RunColumns is the select list over runs alias r that dbscan.ScanRun reads. heartbeat is the
// expression for the heartbeat column, usually RunHeartbeatColumn(r).
func RunColumns(r, heartbeat string) string { return runColumns(r, heartbeat, false) }

// runColumns is RunColumns; a summary selects NULL for the payload, result and execution
// trace, so a list never reads them.
func runColumns(r, heartbeat string, summary bool) string {
	//nolint:goconst // A column list reads as one.
	columns := []string{
		"id", "definition_id", "project_id", "state", "attempt", "payload", "result", "metadata",
		"error", "failure_reason", "triggered_by", "scheduled_at", "started_at", "finished_at",
		"", "next_retry_at", "expires_at", "parent_run_id", "priority", "idempotency_key",
		"job_version", "created_at", "pipeline_step_run_id", "dispatch_trace", "debug_mode",
		"continued_from_run_id", "lineage_depth", fieldTags, "version_id", "created_by", "batch_id",
		"concurrency_key", "dispatch_mode", "is_rollback", "replay_of_run_id", "max_attempts",
		"deadline_at", "timeout_secs_override", fieldRetryingSince, fieldDeclaredError,
		fieldPayloadRef, fieldResultRef, "schedule_id", "schedule_name",
	}
	for i, column := range columns {
		switch {
		case column == "":
			columns[i] = heartbeat
		case summary && (column == fieldPayload || column == fieldResult || column == fieldDispatchTrace):
			columns[i] = "NULL::jsonb"
		default:
			columns[i] = r + "." + column
		}
	}
	return strings.Join(columns, ", ")
}

func runSelectColumns() string { return RunColumns("r", RunHeartbeatColumn("r")) }

// runSummaryColumns is runSelectColumns for the lists the API returns.
func runSummaryColumns() string { return runColumns("r", RunHeartbeatColumn("r"), true) }

// runCacheVersionColumn orders two reads of one run for the status read model.
const runCacheVersionColumn = "(extract(epoch FROM r.updated_at) * 1000000)::bigint"

type runClaimKey struct{}

// WithRunClaim marks ctx as the holder of one claim of a run. Status and heartbeat writes for
// that run are refused with ErrRunConflict once the run has moved to a newer claim, so a worker
// that stalled past its lease cannot overwrite the run it lost.
func WithRunClaim(ctx context.Context, runID string, generation int64) context.Context {
	return WithRunClaims(ctx, map[string]int64{runID: generation})
}

// WithRunClaims is WithRunClaim for the holder of several runs, keyed by run id.
func WithRunClaims(ctx context.Context, generations map[string]int64) context.Context {
	claims := make(map[string]int64, len(generations))
	for runID, generation := range generations {
		if runID != "" && generation > 0 {
			claims[runID] = generation
		}
	}
	if len(claims) == 0 {
		return ctx
	}
	return context.WithValue(ctx, runClaimKey{}, claims)
}

type runSilenceKey struct{}

type runSilence struct {
	runID    string
	lastBeat *time.Time
}

// WithRunSilentSince marks ctx as acting on the silence of a run's holder, last heard at
// lastBeat. A status write for that run is refused with ErrRunConflict once a newer heartbeat has
// arrived, so a holder that was only slow keeps its claim.
func WithRunSilentSince(ctx context.Context, runID string, lastBeat *time.Time) context.Context {
	return context.WithValue(ctx, runSilenceKey{}, runSilence{runID: runID, lastBeat: lastBeat})
}

func runSilentSince(ctx context.Context, runID string) (*time.Time, bool) {
	silence, ok := ctx.Value(runSilenceKey{}).(runSilence)
	if !ok || silence.runID != runID {
		return nil, false
	}
	return silence.lastBeat, true
}

type runUnstartedKey struct{}

// WithRunNeverStarted marks ctx as releasing a run held from before its first start. The start
// window of the run begins when this release queues it. A status
// write for that run is refused with ErrRunConflict once it has started, so a release that read it
// earlier cannot resume it out of a wait it opened since.
func WithRunNeverStarted(ctx context.Context, runID string) context.Context {
	return context.WithValue(ctx, runUnstartedKey{}, runID)
}

func runMustBeUnstarted(ctx context.Context, runID string) bool {
	held, ok := ctx.Value(runUnstartedKey{}).(string)
	return ok && held == runID
}

func runClaimGeneration(ctx context.Context, runID string) (int64, bool) {
	claims, ok := ctx.Value(runClaimKey{}).(map[string]int64)
	if !ok {
		return 0, false
	}
	generation, ok := claims[runID]
	return generation, ok
}

// runUnfinishedStates is the SQL list of the states a run has not ended in.
const runUnfinishedStates = `('scheduled', 'queued', 'running', 'waiting', 'paused')`

// runUnfinishedIndexStates is the same list for index_state, which reads active for a queued and for
// a running run. The state indexes of runs name index_state, so a claim writes none of them. The
// two lists hold the same runs, and a query that names index_state alone can be answered from an
// index without reading the runs. A query for queued or for running runs names both columns:
// index_state picks the index, state decides.
const runUnfinishedIndexStates = `('scheduled', 'active', 'waiting', 'paused')`

// RunCalledIndexStates is the SQL list of every index_state but those of a pipeline run, whose values
// start with pipeline_. A count that names it is answered from an index on index_state alone, where a
// condition on kind reads each run from the table.
const RunCalledIndexStates = `('scheduled', 'active', 'waiting', 'paused',
	'completed', 'failed', 'timed_out', 'expired', 'canceled', 'dead_letter')`

// runProjectLock reads the project of a run about to start work, holding its row until commit.
// FOR KEY SHARE conflicts with the FOR UPDATE of DeleteProject and with nothing a running project
// does, so of a delete and a run that starts at the same moment, the second sees the first: the
// delete finds the run, or the statement that follows reads the project deleted. A project with no
// row is not refused. project is a SQL expression for the project id.
func runProjectLock(project string) string {
	return "run_project AS MATERIALIZED (\n\tSELECT deleted_at FROM projects WHERE id = " + project +
		"\n\tFOR KEY SHARE\n)"
}

const runProjectLive = "NOT EXISTS (SELECT 1 FROM run_project WHERE deleted_at IS NOT NULL)"

// goneWorkflowRun says that runDeleteSQL deletes a workflow run. It names no row of the table it guards.
const goneWorkflowRun = `EXISTS (SELECT 1 FROM gone w WHERE w.kind = 'workflow')`

// runDeleteSQL deletes the runs doomed selects, with every row that hangs off them, and
// publishes run.deleted for each. The link of a workflow run and its cleanup run goes with
// either run: it reads nothing once one of them is gone. doomed is a SELECT of ids from runs that locks the rows.
// Ready-event rows stay for SweepReadyEvents. It leaves a pipeline run alone: its steps hang off it,
// and its event is not run.deleted.
func runDeleteSQL(doomed string) string {
	var side strings.Builder
	for _, table := range sweepRunSideTables {
		side.WriteString("gone_" + table + " AS (DELETE FROM " + table + " x USING gone g WHERE x.run_id = g.id),\n")
	}
	// Only a workflow run has a journal, a pause or a cleanup link. The condition that a workflow run goes names no
	// row of the table, so it is a one-time filter above the scans: a batch of job runs reads no partition of the
	// journal, where a join with gone alone would scan each one.
	for _, table := range workflowRunSideTables {
		side.WriteString("gone_" + table + " AS (DELETE FROM " + table +
			" x USING gone g WHERE x.run_id = g.id AND g.kind = 'workflow' AND " + goneWorkflowRun + "),\n")
	}
	return `
WITH doomed AS (` + doomed + `),
gone AS (
	DELETE FROM runs r USING doomed d WHERE r.id = d.id AND r.kind <> 'pipeline' RETURNING r.*
),
gone_attempts AS (DELETE FROM run_attempts x USING gone g WHERE x.run_id = g.id),
gone_slots AS (DELETE FROM run_slots x USING gone g WHERE x.run_id = g.id),
gone_events AS (DELETE FROM run_events x USING gone g WHERE x.run_id = g.id),
gone_cleanups AS (
	DELETE FROM workflow_cleanups x USING gone g
	WHERE (x.parent_run_id = g.id OR x.cleanup_run_id = g.id) AND g.kind = 'workflow' AND ` + goneWorkflowRun + `
),
` + side.String() + releaseBigValues("gone", ValueOwnerRun) + deleteApprovalsOf("gone") + `run_outbox AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
	SELECT g.project_id, g.environment_id, 'run.deleted', 'run', g.id::text,
	       g.metadata->>'` + domain.RunMetadataTraceParent + `',
	       jsonb_build_object(
	           'run_id', g.id, 'kind', g.kind, 'job_id', g.definition_id, 'project_id', g.project_id,
	           'state', g.state, 'attempt', g.attempt, 'execution_mode', g.dispatch_mode,
	           'created_at', g.created_at)
	FROM gone g
)
SELECT count(*) FROM gone`
}
