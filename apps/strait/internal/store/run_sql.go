package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"strait/internal/dbscan"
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

// A move counts against the run's timeline cap: the first 10,000 events are kept, the next one is
// replaced by a single timeline_truncated row and later ones are only counted. A cancel keeps why
// it happened on its event.
// The level of a state change follows its outcome, so a log drain that filters
// out info still receives the runs that did not succeed.
const runTimelineEffect = `
run_counted AS (
	INSERT INTO run_timeline_counts AS c (run_id, events)
	SELECT m.id, 1 FROM changed m WHERE m.from_state IS DISTINCT FROM m.state
	ON CONFLICT (run_id) DO UPDATE SET
		events = LEAST(c.events + 1, 10001),
		dropped = c.dropped + (c.events >= 10000)::int
	RETURNING c.run_id, c.events, c.dropped
),
run_timeline AS (
	INSERT INTO run_events (run_id, type, level, message, data)
	SELECT m.id,
	       CASE WHEN n.events <= 10000 THEN 'state_changed' ELSE 'timeline_truncated' END,
	       CASE WHEN n.events > 10000 THEN 'info'
	            WHEN m.state IN ('failed', 'timed_out', 'dead_letter') THEN 'error'
	            WHEN m.state = 'canceled' THEN 'warn'
	            ELSE 'info' END,
	       CASE WHEN n.events <= 10000 THEN 'run moved to ' || m.state
	            ELSE 'timeline is full; later events are dropped' END,
	       jsonb_build_object('from', m.from_state, 'to', m.state, 'attempt', m.attempt,
	                          'failure_reason', m.failure_reason)
	       || CASE WHEN m.next_retry_at IS NULL THEN '{}'::jsonb
	               ELSE jsonb_build_object('next_retry_at', m.next_retry_at) END
	       || CASE WHEN m.state = 'canceled' AND m.error IS NOT NULL
	               THEN jsonb_build_object('reason', m.error) ELSE '{}'::jsonb END
	FROM changed m
	JOIN run_counted n ON n.run_id = m.id
	WHERE n.events <= 10000 OR n.dropped = 1
)`

// Outbox rows hold ids, states and times only: inputs, outputs, errors, tags and metadata stay on
// the run. The insert has no RETURNING and no conflict target, which row level security on the
// outbox requires.
const runMovedOutboxEffect = `
run_outbox AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
	SELECT m.project_id, m.environment_id, 'run.state_changed', 'run', m.id::text,
	       jsonb_build_object(
	           'run_id', m.id, 'job_id', m.definition_id, 'project_id', m.project_id,
	           'state', m.state, 'from_state', m.from_state, 'attempt', m.attempt, 'execution_mode', m.dispatch_mode,
	           'created_at', m.created_at, 'scheduled_at', m.scheduled_at, 'started_at', m.started_at,
	           'finished_at', m.finished_at, 'failure_reason', m.failure_reason)
	FROM changed m
	WHERE m.from_state IS DISTINCT FROM m.state
)`

const runCreatedOutboxEffect = `
run_outbox AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
	SELECT m.project_id, m.environment_id, 'run.created', 'run', m.id::text,
	       jsonb_build_object(
	           'run_id', m.id, 'job_id', m.definition_id, 'project_id', m.project_id,
	           'state', m.state, 'attempt', m.attempt, 'execution_mode', m.dispatch_mode,
	           'created_at', m.created_at, 'scheduled_at', m.scheduled_at, 'started_at', m.started_at,
	           'finished_at', m.finished_at, 'failure_reason', m.failure_reason)
	FROM moved m
)`

const runSlotReleaseEffect = `
run_slot_release AS (
	DELETE FROM run_slots s USING changed m
	WHERE s.run_id = m.id AND m.state <> 'running'
)`

// A run that leaves running ends its open attempt, except into waiting or paused, which suspend
// the attempt: the same attempt continues when the run runs again. A run handed back to the queue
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
	SELECT m.id, m.error, m.attempt,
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
		error = CASE WHEN o.outcome IN ('failed', 'timed_out') THEN o.error END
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
		outcome = NULL, finished_at = NULL, duration_ms = NULL, error = NULL, http_status = NULL
)`
}

// runWaitCloseEffect closes the event waits a move ends, so a later event finds no one waiting
// and the reaper cannot time out a run that moved on. A finished run waits for nothing. A run
// that is queued again has stopped waiting for the children it spawned. It reads moved, not
// changed: end_awaited_child closes the waits of a parent it queues, and a statement cannot update
// a row that a function it called has already updated.
//
// Which moves can close a wait is decided before event_triggers is read, from the move alone: a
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
	UPDATE event_triggers t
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
// update on runs and on event_triggers, whether or not it ends a child.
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
		SELECT 1 FROM event_triggers t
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
	SELECT 'step_advance', m.workflow_step_run_id::text, m.project_id, m.environment_id, now() + interval '` + StepAdvanceGrace + `'
	FROM changed m
	WHERE m.workflow_step_run_id IS NOT NULL
	  AND m.from_state IN ` + runUnfinishedStates + ` AND m.state NOT IN ` + runUnfinishedStates + `
	  AND NOT EXISTS (
		SELECT 1 FROM workflow_dead_letters d
		WHERE d.kind = 'step_advance' AND d.subject_id = m.workflow_step_run_id::text)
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
		runTimelineEffect,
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
	effects = append(effects, runWaitCloseEffect, runChainEffect, runStepAdvanceEffect)
	return "," + strings.Join(effects, ",")
}

// RunClaimEffects is RunMoveEffects for moved rows that a claim took from queued into running,
// and for nothing else. A statement is a round trip, and every CTE in it costs the statement the
// setup of its table, and the triggers of that table fire once for the statement whether or not
// the CTE wrote a row. The effects a move into running cannot trigger are left out: it ends no
// child, releases no slot, closes no attempt or event wait, chains and times nothing, because
// each of those is guarded by a state the run has just left or has not reached.
func RunClaimEffects(lease string) string {
	return "," + strings.Join([]string{
		"changed AS NOT MATERIALIZED (SELECT * FROM moved)",
		runTimelineEffect,
		runMovedOutboxEffect,
		runSlotTakeEffect,
		runAttemptOpenEffect(lease, "now()"),
	}, ",")
}

// runTimerEffect gives a run with a run timeout its deadline timer. A run that
// ends first leaves the timer behind; firing it then changes nothing.
func runTimerEffect() string {
	return "run_timer AS (" + timerInsert(`SELECT 'run_deadline', m.id::text, m.project_id, m.environment_id, m.deadline_at
	FROM moved m WHERE m.deadline_at IS NOT NULL`) + ")"
}

// runInsertEffects returns the CTEs that follow moved when moved holds new runs. A statement
// costs a round trip for each of them whether or not it writes: the setup of its table and the
// triggers on it run once for the statement. So the slot and the attempt of a run created already
// running (which no trigger path does) and the child count of a run that has no parent or
// predecessor are in the statement only for a run that has them.
func runInsertEffects(guards int) string {
	effects := []string{runCreatedOutboxEffect, runTimerEffect()}
	if guards&runInsertRunning != 0 {
		effects = append(effects, runSlotTakeEffect, runAttemptOpenEffect(RunNoLease, "COALESCE($"+runInsertHeartbeatArg+"::timestamptz, now())"))
	}
	if guards&runInsertLinked != 0 {
		effects = append(effects, runChildStartEffect)
	}
	return "," + strings.Join(effects, ",")
}

// runInsertHeartbeatArg is the number of the heartbeat parameter, which is the last one so that a
// statement with no attempt to open has no parameter it leaves out.
const runInsertHeartbeatArg = "40"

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
		"job_version", "created_at", "workflow_step_run_id", "dispatch_trace", "debug_mode",
		"continued_from_run_id", "lineage_depth", "tags", "version_id", "created_by", "batch_id",
		"concurrency_key", "dispatch_mode", "is_rollback", "replay_of_run_id", "max_attempts",
		"deadline_at", "timeout_secs_override",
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

// WithRunNeverStarted marks ctx as releasing a run held from before its first start. A status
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

const runInsertColumns = `id, project_id, environment_id, definition_id, version_id, job_version,
	state, failure_reason, attempt, max_attempts, queue_name, priority, concurrency_key,
	dispatch_mode, payload, result, error, metadata, tags, debug_mode, dispatch_trace,
	parent_run_id, root_run_id, workflow_step_run_id, replay_of_run_id, continued_from_run_id,
	lineage_depth, triggered_by, created_by, batch_id, is_rollback, idempotency_key,
	scheduled_at, queued_at, started_at, finished_at, expires_at, next_retry_at, deadline_at,
	timeout_secs_override`

// runInsertState is the state a run is created in. A run made to follow its schedule ($38) is
// scheduled while its scheduled time is ahead of the database clock and queued when it is not;
// any other run keeps the state it names ($6). The process that makes the run does not decide:
// its clock may be off, and the sweep that promotes a scheduled run reads the database's.
const runInsertState = `(CASE WHEN NOT $38::boolean THEN $6::text
		WHEN $31::timestamptz > now() THEN 'scheduled' ELSE 'queued' END)`

// A run is pinned to one version of its job: the one it names, or the one the job's canary picks
// for it, or the current one. The attempt limit and the run timeout are that version's, read from
// the job for the current version, and so are the queue and execution mode of a run that did not
// name its version. A run that names no queue or execution mode, such as a pipeline step's, takes
// the job's. The run timeout counts from the time the run is due. An attempt timeout of the
// run's own is held to that version's, which a canary may have chosen after the caller's was
// checked; a pipeline's run keeps its step's, which may be longer. A job of another
// project, or a version the job does not have, matches no row.
const runInsertValues = `$1::uuid, j.project_id, j.environment_id, j.id, COALESCE(v.version_id, $4::uuid), v.version,
	` + runInsertState + `, $7::text, $8::int,
	COALESCE(NULLIF($9::int, 0), CASE WHEN v.version = j.version THEN j.max_attempts ELSE v.max_attempts END, 1),
	CASE WHEN v.version = j.version OR $37::int IS NULL THEN COALESCE($10::text, j.queue_name) ELSE COALESCE(NULLIF(v.queue_name, ''), $10::text, j.queue_name) END,
	$11::int, $12::text,
	CASE WHEN v.version = j.version OR $37::int IS NULL THEN COALESCE($13::text, j.dispatch_mode) ELSE COALESCE(NULLIF(v.dispatch_mode, ''), $13::text, j.dispatch_mode) END,
	$14::jsonb, $15::jsonb, $16::text, $17::jsonb, $18::jsonb,
	$19::boolean, $20::jsonb, $21::uuid,
	COALESCE((SELECT COALESCE(p.root_run_id, p.id) FROM runs p WHERE p.id = $21::uuid), $21::uuid,
		(SELECT o.root_run_id FROM runs o WHERE o.id = $23::uuid AND o.project_id = $2::uuid)),
	$22::uuid, $23::uuid, $24::uuid, $25::int, $26::text, $27::text, $28::uuid, $29::boolean,
	$30::text, $31::timestamptz,
	CASE WHEN ` + runInsertState + ` = 'queued' THEN now() END,
	$32::timestamptz, $33::timestamptz, GREATEST($31::timestamptz, now()) + $34::interval, now() + $35::interval,
	GREATEST($31::timestamptz, now()) + make_interval(secs => NULLIF(COALESCE(NULLIF($36::int, 0),
		CASE WHEN v.version = j.version THEN j.run_timeout_secs ELSE v.run_timeout_secs END), 0)),
	CASE WHEN $26::text = '` + string(domain.TriggerWorkflow) + `' THEN $39::int
		ELSE LEAST($39::int, CASE WHEN v.version = j.version THEN j.timeout_secs ELSE v.timeout_secs END) END`

// runUnfinishedStates is the SQL list of the states a run has not ended in.
const runUnfinishedStates = `('scheduled', 'queued', 'running', 'waiting', 'paused')`

// runInsertCanaryVersion is the version the newest canary of job j sends a run to, or null when
// it has nothing to say. $37 is the run's canary bucket, null for a run that named its version.
// A rolled back canary keeps runs on its source version until the job is edited.
const runInsertCanaryVersion = `(SELECT CASE
			WHEN c.status = 'active' AND $37::int < c.traffic_pct THEN c.target_version
			WHEN c.status = 'active' THEN c.source_version
			WHEN c.status = 'rolled_back' AND c.target_version = j.version THEN c.source_version
		END
		FROM canary_deployments c
		WHERE c.job_id = j.id AND $37::int IS NOT NULL AND COALESCE($5::int, 0) IN (0, j.version)
		ORDER BY c.created_at DESC, c.id DESC LIMIT 1)`

const runInsertSource = `jobs j
	JOIN job_versions v ON v.job_id = j.id
		AND v.version = COALESCE(` + runInsertCanaryVersion + `, NULLIF($5::int, 0), j.version)`

const runInsertIdempotencyGuard = `
	  AND NOT EXISTS (
		SELECT 1 FROM runs d
		WHERE d.definition_id = j.id AND d.idempotency_key = $30::text
		  AND d.state IN ` + triggerKeyHeldRunStates + `
	  )`

// A run its parent spawns is part of the parent's work, so it cannot start after the parent's
// run timeout. A job chained on the parent's outcome is not.
const runInsertParentDeadlineGuard = `
	  AND NOT EXISTS (SELECT 1 FROM runs p WHERE p.id = $21::uuid AND p.deadline_at <= now())`

func isSpawnedChild(run *domain.JobRun) bool {
	return run.ParentRunID != "" && run.TriggeredBy == domain.TriggerSpawn
}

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

// RunInsert is the statement that creates one run and returns what ScanInsertedRun reads. It returns no row
// when the job does not exist in the run's project, when the project is deleted, when another
// run of the job holds the idempotency key, or when the run is spawned by a parent
// whose run timeout has passed.
type RunInsert struct {
	SQL  string
	Args []any

	// body is the statement up to its final SELECT, which With rebuilds.
	body   string
	writes []RunWrite
}

// RunWrite is a write that the statement creating a run makes exactly when it creates it, so
// that it needs no round trip of its own and cannot be left without its run.
type RunWrite interface {
	// RunWrite returns common table expressions that read the new run from moved, and the
	// name of the one that returns a row when the write was made. bind adds an argument and
	// returns its placeholder.
	RunWrite(bind func(any) string) (expressions, written string)
	// Written receives how many rows that expression returned.
	Written(rows int64)
}

const runInsertResult = `m.created_at, m.job_version, COALESCE(m.version_id::text, ''), m.max_attempts, m.deadline_at,` +
	` m.queue_name, m.dispatch_mode, m.state`

// With returns the insert with the writes added to its statement. A write that finds nothing
// to do reports no rows and leaves the run to be created without it. all fails the statement
// instead, with nothing written, which ErrRunWriteMissed reports: it is for a caller that
// has no transaction to roll back.
func (i RunInsert) With(all bool, writes ...RunWrite) RunInsert {
	args := slices.Clone(i.Args)
	bind := func(arg any) string {
		args = append(args, arg)
		return "$" + strconv.Itoa(len(args))
	}
	var query, result strings.Builder
	query.Grow(len(i.body) + runWritesSize)
	query.WriteString(i.body)
	result.WriteString(runInsertResult)
	for _, write := range writes {
		expressions, written := write.RunWrite(bind)
		query.WriteString(",\n")
		query.WriteString(expressions)
		count := "(SELECT count(*) FROM " + written + ")"
		if all {
			// Dividing by the count is an error when the write did not happen, and rolls
			// the whole statement back.
			count = "1 / " + count
		}
		result.WriteString(", " + count)
	}
	query.WriteString("\nSELECT ")
	query.WriteString(result.String())
	query.WriteString(" FROM moved m")
	return RunInsert{SQL: query.String(), Args: args, body: i.body, writes: writes}
}

// runWritesSize is room for the writes added to a run insert, so that its text is built
// in one allocation.
const runWritesSize = 3072

// runInsertStatement is the text of a run insert: body, which With extends, and the whole
// statement without writes.
type runInsertStatement struct{ body, sql string }

// The guards a run needs select its statement, so each text is built once.
const (
	runInsertKeyed = 1 << iota
	runInsertSpawned
	// runInsertRunning is a run created in the running state, which takes a slot and opens its
	// attempt as it is created.
	runInsertRunning
	// runInsertLinked is a run with a parent or a predecessor, which counts toward theirs.
	runInsertLinked
)

var runInsertStatements = func() (statements [(runInsertKeyed | runInsertSpawned | runInsertRunning | runInsertLinked) + 1]runInsertStatement) {
	for guards := range statements {
		where := "WHERE j.id = $3::uuid AND j.project_id = $2::uuid AND " + runProjectLive
		if guards&runInsertKeyed != 0 {
			where += runInsertIdempotencyGuard
		}
		if guards&runInsertSpawned != 0 {
			where += runInsertParentDeadlineGuard
		}
		body := "WITH " + runProjectLock("$2::uuid") + ",\nmoved AS (\n\tINSERT INTO runs (" + runInsertColumns + ")\n\tSELECT " +
			runInsertValues + "\n\tFROM " + runInsertSource + "\n\t" + where + "\n\tRETURNING NULL::text AS from_state, runs.*\n)" +
			runInsertEffects(guards)
		statements[guards] = runInsertStatement{body: body, sql: body + "\nSELECT " + runInsertResult + " FROM moved m"}
	}
	return statements
}()

// ErrRunWriteMissed is a run insert that was rolled back because one of its writes found
// nothing to do.
var ErrRunWriteMissed = errors.New("run insert: a write made with it did not happen")

// PrepareRunInsert fills the defaults of run (id, attempt, trigger, mode, queue and state) and
// returns the statement that creates it. A run with no state is queued, or scheduled when its
// scheduled time is ahead of the database clock; the statement decides, and ScanInsertedRun
// sets run.Status to the state it gave.
func PrepareRunInsert(run *domain.JobRun) (RunInsert, error) {
	fillRunInsertDefaults(run)
	// A run with no state, or asked to be queued, follows its schedule: the statement gives it
	// the state the database clock says and ScanInsertedRun reads it back. Until then the run
	// reads queued, which is only the guess of a caller that has not seen the row.
	followsSchedule := run.Status == "" || run.Status == domain.RunStateQueued
	if followsSchedule {
		run.Status = domain.RunStateQueued
	}
	jsonColumns, err := marshalRunInsertJSON(run)
	if err != nil {
		return RunInsert{}, err
	}

	var canaryBucket *int
	if !run.VersionNamed {
		canaryBucket = new(domain.CanaryBucket(cmp.Or(run.IdempotencyKey, run.ID)))
	}

	running := !followsSchedule && run.Status == domain.RunStateRunning
	guards := runInsertGuards(run, running)
	statement := runInsertStatements[guards]

	insert := RunInsert{
		SQL:  statement.sql,
		body: statement.body,
		Args: runInsertArgs(run, jsonColumns, canaryBucket, followsSchedule),
	}
	if running {
		insert.Args = append(insert.Args, run.HeartbeatAt)
	}
	return insert, nil
}

func fillRunInsertDefaults(run *domain.JobRun) {
	if run.ID == "" {
		run.ID = uuid.Must(uuid.NewV7()).String()
	}
	if run.Attempt == 0 {
		run.Attempt = 1
	}
	if run.TriggeredBy == "" {
		run.TriggeredBy = domain.TriggerManual
	}
}

// runInsertJSON holds the encoded jsonb columns of a new run.
type runInsertJSON struct {
	tags, metadata, trace []byte
}

func marshalRunInsertJSON(run *domain.JobRun) (runInsertJSON, error) {
	tags, err := marshalRunObject("tags", run.Tags)
	if err != nil {
		return runInsertJSON{}, err
	}
	metadata, err := marshalRunObject(fieldMetadata, run.Metadata)
	if err != nil {
		return runInsertJSON{}, err
	}
	var trace []byte
	if run.ExecutionTrace != nil {
		trace, err = json.Marshal(run.ExecutionTrace)
		if err != nil {
			return runInsertJSON{}, fmt.Errorf("marshal execution trace: %w", err)
		}
	}
	return runInsertJSON{tags: tags, metadata: metadata, trace: trace}, nil
}

// runInsertGuards picks the statement of a new run: running says the caller
// creates it already running.
func runInsertGuards(run *domain.JobRun, running bool) int {
	guards := 0
	if run.IdempotencyKey != "" {
		guards |= runInsertKeyed
	}
	if isSpawnedChild(run) {
		guards |= runInsertSpawned
	}
	if running {
		guards |= runInsertRunning
	}
	if run.ParentRunID != "" || run.ContinuationOf != "" {
		guards |= runInsertLinked
	}
	return guards
}

// runInsertArgs are the parameters of a RunInsert statement, in placeholder order.
func runInsertArgs(run *domain.JobRun, jsonColumns runInsertJSON, canaryBucket *int, followsSchedule bool) []any {
	return []any{
		run.ID,
		run.ProjectID,
		run.JobID,
		dbscan.NilIfEmptyString(run.JobVersionID),
		run.JobVersion,
		run.Status,
		dbscan.NilIfEmptyString(string(run.FailureReason)),
		run.Attempt,
		run.MaxAttemptsOverride,
		dbscan.NilIfEmptyString(run.QueueName),
		run.Priority,
		dbscan.NilIfEmptyString(run.ConcurrencyKey),
		dbscan.NilIfEmptyString(string(run.ExecutionMode)),
		dbscan.NilIfEmptyRawMessage(run.Payload),
		dbscan.NilIfEmptyRawMessage(run.Result),
		dbscan.NilIfEmptyString(run.Error),
		jsonColumns.metadata,
		jsonColumns.tags,
		run.DebugMode,
		jsonColumns.trace,
		dbscan.NilIfEmptyString(run.ParentRunID),
		dbscan.NilIfEmptyString(run.WorkflowStepRunID),
		dbscan.NilIfEmptyString(run.ReplayOfRunID),
		dbscan.NilIfEmptyString(run.ContinuationOf),
		run.LineageDepth,
		run.TriggeredBy,
		dbscan.NilIfEmptyString(run.CreatedBy),
		dbscan.NilIfEmptyString(run.BatchID),
		run.IsRollback,
		dbscan.NilIfEmptyString(run.IdempotencyKey),
		run.ScheduledAt,
		run.StartedAt,
		run.FinishedAt,
		expiryDelay(run.ExpiresAt, run.ScheduledAt),
		retryDelay(run.NextRetryAt),
		run.RunTimeoutSecsOverride,
		canaryBucket,
		followsSchedule,
		run.TimeoutSecsOverride,
	}
}

// ScanInsertedRun reads the row of a RunInsert statement into run: the creation time, the state
// the statement gave the run, and what it pinned, which are the job version, the attempt budget,
// the run deadline, the queue and the execution mode.
func ScanInsertedRun(row pgx.Row, run *domain.JobRun) error {
	return scanInsertedRun(row, run)
}

func scanInsertedRun(row pgx.Row, run *domain.JobRun, written ...any) error {
	var queueName string
	dest := append([]any{
		&run.CreatedAt, &run.JobVersion, &run.JobVersionID, &run.MaxAttempts, &run.DeadlineAt,
		&queueName, &run.ExecutionMode, &run.Status,
	}, written...)
	if err := row.Scan(dest...); err != nil {
		return err
	}
	// A worker run's ready event is routed by the queue of the version it is
	// pinned to. No other read of a run carries a queue name.
	if run.ExecutionMode == domain.ExecutionModeWorker {
		run.QueueName = queueName
	}
	return nil
}

// InsertRun runs a prepared insert on db and reads the new row into run. It returns
// domain.ErrIdempotencyConflict when another run of the job holds the key,
// domain.ErrParentDeadlinePassed when a spawned child's parent is past its run timeout, and
// ErrJobNotFound when the job is not in the run's project or the project is deleted, and
// ErrJobVersionNotFound when the job lacks the run's version.
func InsertRun(ctx context.Context, db DBTX, run *domain.JobRun, insert RunInsert) error {
	rows := make([]int64, len(insert.writes))
	dest := make([]any, len(insert.writes))
	for i := range rows {
		dest[i] = &rows[i]
	}
	err := scanInsertedRun(db.QueryRow(ctx, insert.SQL, insert.Args...), run, dest...)
	if err == nil {
		for i, write := range insert.writes {
			write.Written(rows[i])
		}
		return nil
	}
	var pgErr *pgconn.PgError
	if len(insert.writes) > 0 && errors.As(err, &pgErr) && pgErr.Code == "22012" {
		return fmt.Errorf("%w: %w", ErrRunWriteMissed, err)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if isSpawnedChild(run) {
		var late bool
		if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1::uuid AND project_id = $2::uuid AND deadline_at <= now())`,
			run.ParentRunID, run.ProjectID).Scan(&late); err != nil {
			return fmt.Errorf("look up parent of run: %w", err)
		}
		if late {
			return domain.ErrParentDeadlinePassed
		}
	}
	return runInsertRefusal(ctx, db, run)
}

// runInsertRefusal says why the statement that creates run matched no row.
func runInsertRefusal(ctx context.Context, db DBTX, run *domain.JobRun) error {
	var found, versioned bool
	if err := db.QueryRow(ctx, `SELECT count(*) > 0, count(v.version) > 0 FROM jobs j
		LEFT JOIN job_versions v ON v.job_id = j.id AND v.version = COALESCE(NULLIF($3::int, 0), j.version)
		WHERE j.id = $1::uuid AND j.project_id = $2::uuid
		  AND NOT EXISTS (SELECT 1 FROM projects p WHERE p.id = j.project_id AND p.deleted_at IS NOT NULL)`,
		run.JobID, run.ProjectID, run.JobVersion).Scan(&found, &versioned); err != nil {
		return fmt.Errorf("look up job of run: %w", err)
	}
	switch {
	case !found:
		return ErrJobNotFound
	case !versioned:
		return ErrJobVersionNotFound
	case run.IdempotencyKey != "":
		return domain.ErrIdempotencyConflict
	default:
		return ErrJobNotFound
	}
}

func marshalRunObject(name string, object map[string]string) ([]byte, error) {
	if len(object) == 0 {
		return []byte("{}"), nil
	}
	encoded, err := json.Marshal(object)
	if err != nil {
		return nil, fmt.Errorf("marshal %s: %w", name, err)
	}
	return encoded, nil
}

// runDeleteSQL deletes the runs doomed selects, with every row that hangs off them, and
// publishes run.deleted for each. doomed is a SELECT of ids from runs that locks the rows.
// Ready-event rows stay for SweepReadyEvents.
func runDeleteSQL(doomed string) string {
	var side strings.Builder
	for _, table := range sweepRunSideTables {
		side.WriteString("gone_" + table + " AS (DELETE FROM " + table + " x USING gone g WHERE x.run_id = g.id),\n")
	}
	return `
WITH doomed AS (` + doomed + `),
gone AS (
	DELETE FROM runs r USING doomed d WHERE r.id = d.id RETURNING r.*
),
gone_attempts AS (DELETE FROM run_attempts x USING gone g WHERE x.run_id = g.id),
gone_slots AS (DELETE FROM run_slots x USING gone g WHERE x.run_id = g.id),
gone_events AS (DELETE FROM run_events x USING gone g WHERE x.run_id = g.id),
` + side.String() + `run_outbox AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
	SELECT g.project_id, g.environment_id, 'run.deleted', 'run', g.id::text,
	       jsonb_build_object(
	           'run_id', g.id, 'job_id', g.definition_id, 'project_id', g.project_id,
	           'state', g.state, 'attempt', g.attempt, 'execution_mode', g.dispatch_mode,
	           'created_at', g.created_at)
	FROM gone g
)
SELECT count(*) FROM gone`
}
