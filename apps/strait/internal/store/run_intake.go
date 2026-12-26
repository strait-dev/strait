package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"strait/internal/domain"
)

// Run intake: one statement creates any number of runs, with the outbox row and the deadline timer
// of each. The runs travel as one array per column, so the statement locks each project once, reads
// each job, version and canary once, and fires the statement triggers of each table once, however
// many runs it creates. A single trigger is the same statement with one value per column in place of
// the arrays, so the rules of a new run are here and nowhere else.

// runCreatedOutboxEffect writes the created event of each new run. asked is an expression over moved for who asked for
// the run, or "" for a statement whose runs nobody asked for.
func runCreatedOutboxEffect(asked string) string {
	extra := ""
	if asked != "" {
		extra = " || CASE WHEN " + asked + " IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('asked', " + asked + ") END"
	}
	return `
run_outbox AS (
	INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
	SELECT m.project_id, m.environment_id, 'run.created', 'run', m.id::text, m.trace_parent,
	       jsonb_build_object(
	           'run_id', m.id, 'kind', m.kind, 'job_id', m.definition_id, 'project_id', m.project_id,
	           'state', m.state, 'attempt', m.attempt, 'execution_mode', m.dispatch_mode,
	           'created_at', m.created_at, 'scheduled_at', m.scheduled_at, 'started_at', m.started_at,
	           'finished_at', m.finished_at, 'failure_reason', m.failure_reason)` + extra + `
	FROM moved m
)`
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
// predecessor are in the statement only when one of its runs has them.
func runInsertEffects(guards int, one bool) string {
	asked := ""
	if guards&runInsertAsked != 0 {
		place := runInsertLastArg + 1
		if guards&runInsertRunning != 0 {
			place++
		}
		asked = "$" + strconv.Itoa(place) + "::jsonb"
		if !one {
			asked = "($" + strconv.Itoa(place) + "::jsonb[])[array_position($1::uuid[], m.id)]"
		}
	}
	effects := []string{runCreatedOutboxEffect(asked), runTimerEffect()}
	if guards&runInsertRunning != 0 {
		place := strconv.Itoa(runInsertLastArg + 1)
		heartbeat := "($" + place + "::timestamptz[])[array_position($1::uuid[], m.id)]"
		if one {
			heartbeat = "$" + place + "::timestamptz"
		}
		effects = append(effects, runSlotTakeEffect, runAttemptOpenEffect(RunNoLease, "COALESCE("+heartbeat+", now())"))
	}
	if guards&runInsertLinked != 0 {
		effects = append(effects, runChildStartEffect)
	}
	return "," + strings.Join(effects, ",")
}

// runInsertLastArg is the number of the last parameter every statement has. The heartbeat and then who asked follow it,
// each only in a statement that uses it, so that none has a parameter it leaves out.
const runInsertLastArg = 44

const runInsertColumns = `id, project_id, environment_id, kind, definition_id, version_id, job_version,
	state, failure_reason, attempt, max_attempts, queue_name, priority, concurrency_key,
	dispatch_mode, payload, result, error, metadata, tags, debug_mode, dispatch_trace,
	parent_run_id, root_run_id, pipeline_step_run_id, replay_of_run_id, continued_from_run_id,
	lineage_depth, triggered_by, created_by, batch_id, is_rollback, idempotency_key,
	scheduled_at, queued_at, started_at, finished_at, expires_at, next_retry_at, deadline_at,
	timeout_secs_override, schedule_id, schedule_name`

// runInsertMoved are the columns of moved that the effects, the writes made with an insert and
// the answer read. The payload and the other documents are not among them: moved is stored once
// per statement and read several times. trace_parent is the trace the run was stored with, which its
// created event carries on.
const runInsertMoved = `NULL::text AS from_state, id, project_id, environment_id, kind, definition_id, version_id,
	job_version, state, failure_reason, attempt, max_attempts, queue_name, concurrency_key, dispatch_mode,
	parent_run_id, continued_from_run_id, scheduled_at, started_at, finished_at, deadline_at,
	ready_generation, created_at, metadata->>'` + domain.RunMetadataTraceParent + `' AS trace_parent`

// runInsertInputColumns are the columns a run brings, with their types, in parameter order from $1.
// source is the place of the run's job in runInsertSources.
const runInsertInputColumns = `id uuid, source int, canary_bucket int, version_id uuid, state text, follows_schedule boolean,
	failure_reason text, attempt int, max_attempts int, queue_name text, priority int, concurrency_key text,
	dispatch_mode text, payload jsonb, result jsonb, error text, metadata jsonb, tags jsonb, debug_mode boolean,
	dispatch_trace jsonb, parent_run_id uuid, pipeline_step_run_id uuid, replay_of_run_id uuid,
	continued_from_run_id uuid, lineage_depth int, triggered_by text, created_by text, batch_id uuid,
	is_rollback boolean, idempotency_key text, scheduled_at timestamptz, started_at timestamptz,
	finished_at timestamptz, expires_in interval, retry_in interval, run_timeout_secs int, timeout_secs int,
	schedule_id uuid, schedule_name text`

// runInsertInput is the runs of the statement: one array per column, or for one run one value per
// column. PostgreSQL guesses the rows of an array it has not seen, finds that guess dearer than the
// one row it sees, and so plans a statement with arrays again on every call, which costs a single
// trigger more than the insert. With plain values it keeps the plan.
func runInsertInput(one bool) string {
	var names, values []string
	for column := range strings.SplitSeq(runInsertInputColumns, ",") {
		name, columnType, _ := strings.Cut(strings.TrimSpace(column), " ")
		value := "$" + strconv.Itoa(len(values)+1) + "::" + columnType
		if !one {
			value += "[]"
		}
		names, values = append(names, name), append(values, value)
	}
	from := "unnest(" + strings.Join(values, ", ") + ")"
	if one {
		from = "(VALUES (" + strings.Join(values, ", ") + "))"
	}
	return from + " AS i(" + strings.Join(names, ", ") + ")"
}

// runInsertSources reads what the runs take from their jobs, once per distinct job and version
// asked for, and locks each project once, in id order.
//
// A run is pinned to one version of its job: the one it names, or the one the job's canary picks
// for it, or the current one. An active canary splits the buckets (0 to 99) in two bands, each with
// its version; a run joins the band its bucket is in. A canary that was rolled back keeps runs on
// its source version until the job is edited, and any other has nothing to say. A run that names
// its version is not asked to a canary.
//
// The limits are the pinned version's, read from the job for the current version. version_queue
// and version_mode are set only where they win over the run's own, which is when a canary or the
// caller's stale read of the job led to another version than the current one.
//
// A job of another project, a version the job does not have, or a deleted project matches no row.
// A project with no row is not refused.
func runInsertSources(one bool) string {
	projects := "ANY($44::uuid[])"
	asked := `unnest($40::uuid[], $41::uuid[], $42::int[], $43::boolean[])
		WITH ORDINALITY AS a(project_id, definition_id, version, version_named, ord)`
	if one {
		projects = "$44::uuid"
		asked = "(VALUES ($40::uuid, $41::uuid, $42::int, $43::boolean, 1)) AS a(project_id, definition_id, version, version_named, ord)"
	}
	return `run_projects AS MATERIALIZED (
	SELECT id, deleted_at FROM projects WHERE id = ` + projects + `
	ORDER BY id
	FOR KEY SHARE
),
run_sources AS MATERIALIZED (
	SELECT a.ord, band.from_bucket, band.to_bucket,
		j.id AS definition_id, j.project_id, j.environment_id, v.version_id, v.version,
		CASE WHEN v.version = j.version THEN j.max_attempts ELSE v.max_attempts END AS max_attempts,
		CASE WHEN v.version = j.version THEN j.run_timeout_secs ELSE v.run_timeout_secs END AS run_timeout_secs,
		CASE WHEN v.version = j.version THEN j.timeout_secs ELSE v.timeout_secs END AS timeout_secs,
		CASE WHEN v.version <> j.version AND NOT a.version_named THEN NULLIF(v.queue_name, '') END AS version_queue,
		CASE WHEN v.version <> j.version AND NOT a.version_named THEN NULLIF(v.dispatch_mode, '') END AS version_mode,
		j.queue_name AS job_queue, j.dispatch_mode AS job_mode
	FROM ` + asked + `
	JOIN jobs j ON j.id = a.definition_id AND j.project_id = a.project_id
	LEFT JOIN LATERAL (
		SELECT c.status, c.traffic_pct, c.source_version, c.target_version
		FROM canary_deployments c
		WHERE c.job_id = j.id AND NOT a.version_named AND a.version IN (0, j.version)
		ORDER BY c.created_at DESC, c.id DESC LIMIT 1
	) c ON true
	CROSS JOIN LATERAL (VALUES
		(0, CASE WHEN c.status = 'active' THEN c.traffic_pct ELSE 100 END,
			CASE WHEN c.status = 'active' THEN c.target_version
				WHEN c.status = 'rolled_back' AND c.target_version = j.version THEN c.source_version END),
		(CASE WHEN c.status = 'active' THEN c.traffic_pct ELSE 100 END, 100, c.source_version)
	) AS band(from_bucket, to_bucket, version)
	JOIN job_versions v ON v.job_id = j.id
		AND v.version = COALESCE(band.version, NULLIF(a.version, 0), j.version)
	WHERE band.from_bucket < band.to_bucket
	  AND NOT EXISTS (SELECT 1 FROM run_projects p WHERE p.id = j.project_id AND p.deleted_at IS NOT NULL)
)`
}

// runInsertState is the state a run is created in. A run made to follow its schedule is
// scheduled while its scheduled time is ahead of the database clock and queued when it is not;
// any other run keeps the state it names. The process that makes the run does not decide:
// its clock may be off, and the sweep that promotes a scheduled run reads the database's.
const runInsertState = `(CASE WHEN NOT i.follows_schedule THEN i.state
		WHEN i.scheduled_at > now() THEN 'scheduled' ELSE 'queued' END)`

// runInsertDeadline is when the run's own run timeout passes, or for the run of a pipeline step the
// deadline of its pipeline run when that is sooner. NULL sets no bound.
const runInsertDeadline = `LEAST(GREATEST(i.scheduled_at, now()) + make_interval(secs => NULLIF(COALESCE(NULLIF(i.run_timeout_secs, 0), s.run_timeout_secs), 0)),
		CASE WHEN i.pipeline_step_run_id IS NOT NULL
			THEN (SELECT w.deadline_at FROM pipeline_step_runs sr JOIN runs w ON w.id = sr.pipeline_run_id AND w.kind = 'pipeline'
				WHERE sr.id = i.pipeline_step_run_id) END)`

// runInsertChildDeadline is runInsertDeadline for a statement that can hold a spawned child, whose
// work is part of its parent's: the earlier of its own deadline and the parent's, where a NULL
// sets no bound.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const runInsertChildDeadline = `LEAST(` + runInsertDeadline + `,
		CASE WHEN i.triggered_by = '` + string(domain.TriggerSpawn) + `'
			THEN (SELECT p.deadline_at FROM runs p WHERE p.id = i.parent_run_id) END)`

// A run that names no queue or execution mode, such as a pipeline step's, takes the job's. The run
// timeout counts from the time the run is due. An attempt timeout of the run's own is held to its
// version's, which a canary may have chosen after the caller's was checked; a pipeline's run keeps
// its step's, which may be longer.
//
// run-kinds: job. The statement names the job.
const runInsertValues = `i.id, s.project_id, s.environment_id, 'job', s.definition_id, COALESCE(s.version_id, i.version_id), s.version,
	` + runInsertState + `, i.failure_reason, i.attempt,
	COALESCE(NULLIF(i.max_attempts, 0), s.max_attempts, 1),
	COALESCE(s.version_queue, i.queue_name, s.job_queue), i.priority, i.concurrency_key,
	COALESCE(s.version_mode, i.dispatch_mode, s.job_mode),
	i.payload, i.result, i.error, i.metadata, i.tags, i.debug_mode, i.dispatch_trace, i.parent_run_id,
	CASE WHEN i.parent_run_id IS NOT NULL
			THEN COALESCE((SELECT COALESCE(p.root_run_id, p.id) FROM runs p WHERE p.id = i.parent_run_id), i.parent_run_id)
		WHEN i.replay_of_run_id IS NOT NULL
			THEN (SELECT o.root_run_id FROM runs o WHERE o.id = i.replay_of_run_id AND o.project_id = s.project_id) END,
	i.pipeline_step_run_id, i.replay_of_run_id, i.continued_from_run_id, i.lineage_depth,
	i.triggered_by, i.created_by, i.batch_id, i.is_rollback, i.idempotency_key, i.scheduled_at,
	CASE WHEN ` + runInsertState + ` = 'queued' THEN now() END,
	i.started_at, i.finished_at, GREATEST(i.scheduled_at, now()) + i.expires_in, now() + i.retry_in,
	` + runInsertDeadline + `,
	CASE WHEN i.triggered_by = '` + string(domain.TriggerPipeline) + `' THEN i.timeout_secs
		ELSE LEAST(i.timeout_secs, s.timeout_secs) END,
	i.schedule_id, i.schedule_name`

// state-ok: idx_runs_idempotency finds the runs of the key.
//
// run-kinds: job. The statement names the job.
const runInsertIdempotencyGuard = `
	  AND NOT EXISTS (
		SELECT 1 FROM runs d
		WHERE d.definition_id = s.definition_id AND d.idempotency_key = i.idempotency_key
		  AND d.state IN ` + triggerKeyHeldRunStates + `
	  )`

// A run its parent spawns is part of the parent's work, so it cannot start after the parent's
// run timeout.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const runInsertParentDeadlineGuard = `
	  AND NOT EXISTS (
		SELECT 1 FROM runs p
		WHERE i.triggered_by = '` + string(domain.TriggerSpawn) + `' AND p.id = i.parent_run_id AND p.deadline_at <= now()
	  )`

func isSpawnedChild(run *domain.JobRun) bool {
	return run.ParentRunID != "" && run.TriggeredBy == domain.TriggerSpawn
}

// RunInsert is the statement that creates one run and returns what scanInsertedRun reads. It returns no row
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

// runInsertStatement is the text of a run insert: the statement that creates one run, its body,
// which With extends, and the statement that creates many and answers for each by id.
type runInsertStatement struct{ body, one, many string }

// The guards the runs of a statement need select it, so each text is built once.
const (
	runInsertKeyed = 1 << iota
	runInsertSpawned
	// runInsertRunning is a run created in the running state, which takes a slot and opens its
	// attempt as it is created.
	runInsertRunning
	// runInsertLinked is a run with a parent or a predecessor, which counts toward theirs.
	runInsertLinked
	// runInsertAsked is a run somebody asked for, which its created event says.
	runInsertAsked
)

var runInsertStatements = func() (statements [(runInsertKeyed | runInsertSpawned | runInsertRunning | runInsertLinked | runInsertAsked) + 1]runInsertStatement) {
	for guards := range statements {
		var where string
		values := runInsertValues
		if guards&runInsertKeyed != 0 {
			where += runInsertIdempotencyGuard
		}
		if guards&runInsertSpawned != 0 {
			where += runInsertParentDeadlineGuard
			values = strings.Replace(values, runInsertDeadline, runInsertChildDeadline, 1)
		}
		body := func(one bool) string {
			return "WITH " + runInsertSources(one) + ",\nmoved AS (\n\tINSERT INTO runs (" + runInsertColumns + ")\n\tSELECT " +
				values + "\n\tFROM " + runInsertInput(one) +
				"\n\tJOIN run_sources s ON s.ord = i.source AND s.from_bucket <= i.canary_bucket AND i.canary_bucket < s.to_bucket" +
				"\n\tWHERE true" + where + "\n\tRETURNING " + runInsertMoved + "\n)" + runInsertEffects(guards, one)
		}
		statements[guards] = runInsertStatement{
			body: body(true),
			one:  body(true) + "\nSELECT " + runInsertResult + " FROM moved m",
			many: body(false) + "\nSELECT m.id::text, " + runInsertResult + " FROM moved m",
		}
	}
	return statements
}()

// ErrRunWriteMissed is a run insert that was rolled back because one of its writes found
// nothing to do.
var ErrRunWriteMissed = errors.New("run insert: a write made with it did not happen")

// PrepareRunInsert fills the defaults of run (id, attempt, trigger, mode, queue and state) and
// returns the statement that creates it. A run with no state is queued, or scheduled when its
// scheduled time is ahead of the database clock; the statement decides, and scanInsertedRun
// sets run.Status to the state it gave.
func PrepareRunInsert(run *domain.JobRun) (RunInsert, error) {
	guards, columns, err := prepareRunInserts([]*domain.JobRun{run})
	if err != nil {
		return RunInsert{}, err
	}
	statement := runInsertStatements[guards]
	return RunInsert{SQL: statement.one, body: statement.body, Args: columns.args(guards, true)}, nil
}

// prepareRunInserts fills the defaults of runs and returns the guards and the columns of the
// statement that creates them.
func prepareRunInserts(runs []*domain.JobRun) (guards int, columns *runInsertColumnSet, err error) {
	columns = newRunInsertColumns(len(runs))
	for i, run := range runs {
		fillRunInsertDefaults(run)
		// A run with no state, or asked to be queued, follows its schedule: the statement gives it
		// the state the database clock says and scanInsertedRun reads it back. Until then the run
		// reads queued, which is only the guess of a caller that has not seen the row.
		followsSchedule := run.Status == "" || run.Status == domain.RunStateQueued
		if followsSchedule {
			run.Status = domain.RunStateQueued
		}
		if err := columns.set(i, run, followsSchedule); err != nil {
			return 0, nil, err
		}
		guards |= runInsertGuards(run)
	}
	return guards, columns, nil
}

func fillRunInsertDefaults(run *domain.JobRun) {
	if run.ID == "" {
		run.ID = domain.NewIDString()
	}
	if run.Attempt == 0 {
		run.Attempt = 1
	}
	if run.TriggeredBy == "" {
		run.TriggeredBy = domain.TriggerManual
	}
	run.TraceID = domain.RunTraceID(run.Metadata)
}

// runInsertGuards are the guards one run adds to its statement.
func runInsertGuards(run *domain.JobRun) int {
	guards := 0
	if run.IdempotencyKey != "" {
		guards |= runInsertKeyed
	}
	if isSpawnedChild(run) {
		guards |= runInsertSpawned
	}
	if run.Status == domain.RunStateRunning {
		guards |= runInsertRunning
	}
	if run.ParentRunID != "" || run.ContinuationOf != "" {
		guards |= runInsertLinked
	}
	if len(run.Asked) > 0 {
		guards |= runInsertAsked
	}
	return guards
}

// runInsertSource is what decides the job row a run reads: runs that share it share one row of
// run_sources.
type runInsertSource struct {
	projectID, jobID string
	version          int
	versionNamed     bool
}

// runInsertColumnSet holds the runs of a statement as one slice per column, in the order of
// runInsertInput, and the distinct jobs and projects they need.
type runInsertColumnSet struct {
	ids                              []string
	source, canaryBucket             []int
	versionIDs                       []*string
	state                            []string
	followsSchedule                  []bool
	failureReason                    []*string
	attempt, maxAttempts             []int
	queueName                        []*string
	priority                         []int
	concurrencyKey, dispatchMode     []*string
	payload, result                  [][]byte
	runError                         []*string
	metadata, tags                   [][]byte
	debugMode                        []bool
	trace                            [][]byte
	parent, step, replayOf, previous []*string
	lineageDepth                     []int
	triggeredBy                      []string
	createdBy, batchID               []*string
	isRollback                       []bool
	idempotencyKey                   []*string
	scheduledAt, startedAt           []*time.Time
	finishedAt                       []*time.Time
	expiresIn, retryIn               []pgtype.Interval
	runTimeoutSecs, timeoutSecs      []int
	scheduleID, scheduleName         []*string
	heartbeatAt                      []*time.Time
	asked                            [][]byte

	// The runs of one request mostly share a job, so the map of sources is made for the second one.
	lastSource  runInsertSource
	lastOrder   int
	sourceOrder map[runInsertSource]int
	sources     struct {
		projectIDs, jobIDs []string
		versions           []int
		versionNamed       []bool
	}
	projectIDs []string

	encodedTags, encodedMetadata runObjectEncoder
}

// newRunInsertColumns makes every column n long. The columns of one type share one array, so a
// single trigger, which is a batch of one, does not pay an allocation per column.
//
//nolint:mnd // each number is how many columns of the type are taken below
func newRunInsertColumns(n int) *runInsertColumnSet {
	ints := columnsOf[int](n, 8)
	texts := columnsOf[string](n, 3)
	nullTexts := columnsOf[*string](n, 15)
	flags := columnsOf[bool](n, 3)
	documents := columnsOf[[]byte](n, 6)
	times := columnsOf[*time.Time](n, 4)
	intervals := columnsOf[pgtype.Interval](n, 2)
	return &runInsertColumnSet{
		ids: texts(), state: texts(), triggeredBy: texts(),
		source: ints(), canaryBucket: ints(), attempt: ints(), maxAttempts: ints(), priority: ints(),
		lineageDepth: ints(), runTimeoutSecs: ints(), timeoutSecs: ints(),
		versionIDs: nullTexts(), failureReason: nullTexts(), queueName: nullTexts(), concurrencyKey: nullTexts(),
		dispatchMode: nullTexts(), runError: nullTexts(), parent: nullTexts(), step: nullTexts(),
		replayOf: nullTexts(), previous: nullTexts(), createdBy: nullTexts(), batchID: nullTexts(),
		idempotencyKey: nullTexts(), scheduleID: nullTexts(), scheduleName: nullTexts(),
		followsSchedule: flags(), debugMode: flags(), isRollback: flags(),
		payload: documents(), result: documents(), metadata: documents(), tags: documents(), trace: documents(),
		asked:       documents(),
		scheduledAt: times(), startedAt: times(), finishedAt: times(), heartbeatAt: times(),
		expiresIn: intervals(), retryIn: intervals(),
		encodedTags:     runObjectEncoder{name: fieldTags},
		encodedMetadata: runObjectEncoder{name: fieldMetadata},
	}
}

// columnsOf returns a function that hands out count columns of n values from one array.
func columnsOf[T any](n, count int) func() []T {
	array := make([]T, n*count)
	return func() []T {
		column := array[:n:n]
		array = array[n:]
		return column
	}
}

// set puts run at i of every column. The columns point at the texts and times of the run, so the
// statement must be sent before the run changes.
//
//nolint:maintidx // one assignment per column of the insert
func (c *runInsertColumnSet) set(i int, run *domain.JobRun, followsSchedule bool) error {
	tags, err := c.encodedTags.encode(run.Tags)
	if err != nil {
		return err
	}
	metadata, err := c.encodedMetadata.encode(run.Metadata)
	if err != nil {
		return err
	}
	var trace []byte
	if run.ExecutionTrace != nil {
		if trace, err = json.Marshal(run.ExecutionTrace); err != nil {
			return fmt.Errorf("marshal execution trace: %w", err)
		}
	}
	// A run that names its version asks no canary, so its bucket is any that is in range.
	bucket := 0
	if !run.VersionNamed {
		bucket = domain.CanaryBucket(cmp.Or(run.IdempotencyKey, run.ID))
	}

	c.ids[i] = run.ID
	c.source[i] = c.sourceOf(run)
	c.canaryBucket[i] = bucket
	c.versionIDs[i] = textOrNull(&run.JobVersionID)
	c.state[i] = string(run.Status)
	c.followsSchedule[i] = followsSchedule
	c.failureReason[i] = textOrNull((*string)(&run.FailureReason))
	c.attempt[i] = run.Attempt
	c.maxAttempts[i] = run.MaxAttemptsOverride
	c.queueName[i] = textOrNull(&run.QueueName)
	c.priority[i] = run.Priority
	c.concurrencyKey[i] = textOrNull(&run.ConcurrencyKey)
	c.dispatchMode[i] = textOrNull((*string)(&run.ExecutionMode))
	c.payload[i] = documentOrNull(run.Payload)
	c.result[i] = documentOrNull(run.Result)
	c.runError[i] = textOrNull(&run.Error)
	c.metadata[i] = metadata
	c.tags[i] = tags
	c.debugMode[i] = run.DebugMode
	c.trace[i] = trace
	c.parent[i] = textOrNull(&run.ParentRunID)
	c.step[i] = textOrNull(&run.PipelineStepRunID)
	c.replayOf[i] = textOrNull(&run.ReplayOfRunID)
	c.previous[i] = textOrNull(&run.ContinuationOf)
	c.lineageDepth[i] = run.LineageDepth
	c.triggeredBy[i] = run.TriggeredBy
	c.createdBy[i] = textOrNull(&run.CreatedBy)
	c.batchID[i] = textOrNull(&run.BatchID)
	c.isRollback[i] = run.IsRollback
	c.idempotencyKey[i] = textOrNull(&run.IdempotencyKey)
	c.scheduledAt[i] = run.ScheduledAt
	c.startedAt[i] = run.StartedAt
	c.finishedAt[i] = run.FinishedAt
	c.expiresIn[i] = expiryDelay(run.ExpiresAt, run.ScheduledAt)
	c.retryIn[i] = retryDelay(run.NextRetryAt)
	c.runTimeoutSecs[i] = run.RunTimeoutSecsOverride
	c.timeoutSecs[i] = run.TimeoutSecsOverride
	c.scheduleID[i] = textOrNull(&run.ScheduleID)
	c.scheduleName[i] = textOrNull(&run.ScheduleName)
	c.heartbeatAt[i] = run.HeartbeatAt
	c.asked[i] = documentOrNull(run.Asked)
	return nil
}

// sourceOf returns the place of run's job among the sources, counted from 1 as WITH ORDINALITY
// does, and adds it when no earlier run asked for it.
func (c *runInsertColumnSet) sourceOf(run *domain.JobRun) int {
	source := runInsertSource{
		projectID: run.ProjectID, jobID: run.JobID, version: run.JobVersion, versionNamed: run.VersionNamed,
	}
	if n := len(c.sources.jobIDs); n > 0 {
		if source == c.lastSource {
			return c.lastOrder
		}
		if order, ok := c.sourceOrder[source]; ok {
			return order
		}
	}
	c.sources.projectIDs = append(c.sources.projectIDs, source.projectID)
	c.sources.jobIDs = append(c.sources.jobIDs, source.jobID)
	c.sources.versions = append(c.sources.versions, source.version)
	c.sources.versionNamed = append(c.sources.versionNamed, source.versionNamed)
	if !slices.Contains(c.projectIDs, run.ProjectID) {
		c.projectIDs = append(c.projectIDs, run.ProjectID)
	}
	order := len(c.sources.jobIDs)
	if order > 1 {
		if c.sourceOrder == nil {
			c.sourceOrder = map[runInsertSource]int{c.lastSource: c.lastOrder}
		}
		c.sourceOrder[source] = order
	}
	c.lastSource, c.lastOrder = source, order
	return order
}

// args are the parameters of a runInsertStatement, in placeholder order: the arrays, or the values
// of the only run.
func (c *runInsertColumnSet) args(guards int, one bool) []any {
	args := []any{
		param(c.ids, one), param(c.source, one), param(c.canaryBucket, one), param(c.versionIDs, one),
		param(c.state, one), param(c.followsSchedule, one), param(c.failureReason, one), param(c.attempt, one),
		param(c.maxAttempts, one), param(c.queueName, one), param(c.priority, one), param(c.concurrencyKey, one),
		param(c.dispatchMode, one), param(c.payload, one), param(c.result, one), param(c.runError, one),
		param(c.metadata, one), param(c.tags, one), param(c.debugMode, one), param(c.trace, one), param(c.parent, one),
		param(c.step, one), param(c.replayOf, one), param(c.previous, one), param(c.lineageDepth, one),
		param(c.triggeredBy, one), param(c.createdBy, one), param(c.batchID, one), param(c.isRollback, one),
		param(c.idempotencyKey, one), param(c.scheduledAt, one), param(c.startedAt, one), param(c.finishedAt, one),
		param(c.expiresIn, one), param(c.retryIn, one), param(c.runTimeoutSecs, one), param(c.timeoutSecs, one),
		param(c.scheduleID, one), param(c.scheduleName, one),
		param(c.sources.projectIDs, one), param(c.sources.jobIDs, one), param(c.sources.versions, one),
		param(c.sources.versionNamed, one), param(c.projectIDs, one),
	}
	if guards&runInsertRunning != 0 {
		args = append(args, param(c.heartbeatAt, one))
	}
	if guards&runInsertAsked != 0 {
		args = append(args, param(c.asked, one))
	}
	return args
}

func param[T any](column []T, one bool) any {
	if one {
		return column[0]
	}
	return column
}

func textOrNull(value *string) *string {
	if *value == "" {
		return nil
	}
	return value
}

func documentOrNull(value json.RawMessage) []byte {
	if len(value) == 0 {
		return nil
	}
	return value
}

// scanInsertedRun reads the row of a RunInsert statement into run: the creation time, the state
// the statement gave the run, and what it pinned, which are the job version, the attempt budget,
// the run deadline, the queue and the execution mode. written receives the counts of its writes.
func scanInsertedRun(row pgx.Row, run *domain.JobRun, written ...any) error {
	var queueName string
	dest := append([]any{
		&run.CreatedAt, &run.JobVersion, &run.JobVersionID, &run.MaxAttempts, &run.DeadlineAt,
		&queueName, &run.ExecutionMode, &run.Status,
	}, written...)
	if err := row.Scan(dest...); err != nil {
		return err
	}
	setInsertedQueue(run, queueName)
	return nil
}

// setInsertedQueue keeps the queue of the version a worker run is pinned to, which routes its ready
// event. No other read of a run carries a queue name.
func setInsertedQueue(run *domain.JobRun, queueName string) {
	if run.ExecutionMode == domain.ExecutionModeWorker {
		run.QueueName = queueName
	}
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
		if run.PayloadRef != nil {
			return attachRunPayload(ctx, db, run)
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
	return runInsertRefusal(ctx, db, run)
}

// InsertRuns creates all of runs with one statement and reads the new rows into them. A run that
// is refused fails the call with the error InsertRun gives it, and the first one in order is
// reported. The others are written by then, so db must be a transaction that the caller rolls
// back on an error.
func InsertRuns(ctx context.Context, db DBTX, runs []*domain.JobRun) error {
	if len(runs) == 0 {
		return nil
	}
	guards, columns, err := prepareRunInserts(runs)
	if err != nil {
		return err
	}
	byID := make(map[string]*domain.JobRun, len(runs))
	for _, run := range runs {
		byID[strings.ToLower(run.ID)] = run
	}
	rows, err := db.Query(ctx, runInsertStatements[guards].many, columns.args(guards, false)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, versionID, queueName string
		var createdAt time.Time
		var version, maxAttempts int
		var deadlineAt *time.Time
		var mode domain.ExecutionMode
		var state domain.RunStateName
		if err := rows.Scan(&id, &createdAt, &version, &versionID, &maxAttempts, &deadlineAt, &queueName, &mode, &state); err != nil {
			return fmt.Errorf("read inserted run: %w", err)
		}
		run, ok := byID[id]
		if !ok {
			return fmt.Errorf("read inserted run: unexpected run %s", id)
		}
		delete(byID, id)
		run.CreatedAt, run.JobVersion, run.JobVersionID, run.MaxAttempts = createdAt, version, versionID, maxAttempts
		run.DeadlineAt, run.ExecutionMode, run.Status = deadlineAt, mode, state
		setInsertedQueue(run, queueName)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, run := range runs {
		if _, missing := byID[strings.ToLower(run.ID)]; missing {
			return runInsertRefusal(ctx, db, run)
		}
	}
	return attachRunPayloads(ctx, db, runs)
}

// attachRunPayloads makes each run with a stored payload an owner of it. Runs without one take no statement.
func attachRunPayloads(ctx context.Context, db DBTX, runs []*domain.JobRun) error {
	for _, run := range runs {
		if run.PayloadRef == nil {
			continue
		}
		if err := attachRunPayload(ctx, db, run); err != nil {
			return err
		}
	}
	return nil
}

// runInsertRefusal says why the statement that creates run matched no row for it.
func runInsertRefusal(ctx context.Context, db DBTX, run *domain.JobRun) error {
	if isSpawnedChild(run) {
		var late bool
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1::uuid AND project_id = $2::uuid AND deadline_at <= now())`,
			run.ParentRunID, run.ProjectID).Scan(&late); err != nil {
			return fmt.Errorf("look up parent of run: %w", err)
		}
		if late {
			return domain.ErrParentDeadlinePassed
		}
	}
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

// runObjectEncoder encodes the string maps of many runs. The runs of one request mostly carry the
// same tags and metadata, so a map equal to the one before it answers with the same bytes.
type runObjectEncoder struct {
	name    string
	last    map[string]string
	encoded []byte
}

func (e *runObjectEncoder) encode(object map[string]string) ([]byte, error) {
	if e.encoded != nil && maps.Equal(e.last, object) {
		return e.encoded, nil
	}
	encoded, err := marshalRunObject(e.name, object)
	if err != nil {
		return nil, err
	}
	e.last, e.encoded = object, encoded
	return encoded, nil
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
