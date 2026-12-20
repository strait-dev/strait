package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// A row of schedules says what a schedule starts and when the schedule leader looks at it next. Every change of a
// schedule, and every change that turns its target off or on, writes next_fire_at in its own transaction, so the value
// a pass read names the state the pass acts on. Like the fire claims, the functions here join the transaction bound
// to ctx.

// ScheduleKind says what a schedule starts.
type ScheduleKind = domain.ScheduleTargetKind

const (
	ScheduleKindJob      = domain.ScheduleTargetJob
	ScheduleKindPipeline = domain.ScheduleTargetPipeline
	ScheduleKindWorkflow = domain.ScheduleTargetWorkflow
)

// ScheduleKey names one schedule and its target. ID alone identifies the schedule.
type ScheduleKey struct {
	ID       string
	Kind     ScheduleKind
	TargetID string
}

// ScheduledWorkflow is what the leader reads of the workflow of a schedule.
type ScheduledWorkflow struct {
	ID        string
	ProjectID string
	Enabled   bool
	Archived  bool
	// EnvironmentArchived says that the environment of the workflow takes no run.
	EnvironmentArchived bool
	// InputSchema is the input schema of the current version, nil for none.
	InputSchema json.RawMessage
}

// Schedule is a due row with the target it fires.
type Schedule struct {
	Key       ScheduleKey
	ProjectID string
	Name      string
	Cron      string
	// Timezone is the schedule's, else the project's.
	Timezone      string
	OverlapPolicy domain.CronOverlapPolicy
	Payload       json.RawMessage
	// NextFireAt is when the row asked to be looked at.
	NextFireAt time.Time
	// PendingSince is set when a fire was put off, to the watermark it had.
	PendingSince *time.Time
	// Attempts counts the times in a row the fire was put off.
	Attempts int
	// ProjectBlocked marks a project that is suspended or deleted.
	ProjectBlocked bool
	// Job, Pipeline or Workflow is set to match Key.Kind. All are nil when the target is gone. Schedules of one
	// target share it, so it is not to be changed.
	Job      *domain.Job
	Pipeline *domain.Pipeline
	Workflow *ScheduledWorkflow
}

// Watermark is the earliest scheduled time that is not decided yet.
func (s Schedule) Watermark() time.Time {
	if s.PendingSince != nil {
		return *s.PendingSince
	}
	return s.NextFireAt
}

// DueSchedules are the rows that were due at Now, the database clock.
type DueSchedules struct {
	Now       time.Time
	Schedules []Schedule
}

// ScheduleMove writes where a schedule looks next. Seen is the NextFireAt the
// caller read: a row that changed since is left as it is.
type ScheduleMove struct {
	Key          ScheduleKey
	Seen         time.Time
	Next         time.Time
	PendingSince *time.Time
	Attempts     int
	// Outcome, when set, is what the schedule shows of the time that was decided.
	Outcome *ScheduleOutcome
}

// ScheduleOutcome is how a scheduled time was decided: with the run RunID, or without one for RefusedReason.
type ScheduleOutcome struct {
	ScheduledAt   time.Time
	RunID         string
	RefusedReason string
}

// ErrScheduleChanged means that a schedule changed, or was paused or deleted, after the pass that wants to create its
// run read it. The run is not created.
var ErrScheduleChanged = errors.New("schedule changed since it was read")

// ScheduleFire names the schedule a run is created for. Seen is the NextFireAt the pass read, and Key the fire key.
type ScheduleFire struct {
	ScheduleID string
	Name       string
	Seen       time.Time
	Key        string
}

type scheduleFireKey struct{}

// WithScheduleFire marks ctx as creating the pipeline or workflow run of a schedule fire. The transaction that creates
// the run then holds the schedule and refuses with ErrScheduleChanged when it is no longer the one the pass read, so
// an answered delete, pause or change is never followed by a run (specs/schedule-edits). The run keeps the id and the
// name of the schedule. A job run is created in the transaction that took its schedule and needs no mark.
func WithScheduleFire(ctx context.Context, fire ScheduleFire) context.Context {
	return context.WithValue(ctx, scheduleFireKey{}, fire)
}

// scheduleFireOf returns the fire that creates a run with the fire key, if ctx carries it. Any other run created under
// the same ctx, such as the one of a nested pipeline, is not the fire's.
func scheduleFireOf(ctx context.Context, key string) (ScheduleFire, bool) {
	fire, ok := ctx.Value(scheduleFireKey{}).(ScheduleFire)
	return fire, ok && key != "" && fire.Key == key
}

// holdScheduleFire holds the schedule of a fire until the transaction ends, or returns ErrScheduleChanged. The caller
// holds the target already: every change locks the target and then its schedules.
func (q *Queries) holdScheduleFire(ctx context.Context, projectID string, fire ScheduleFire) error {
	var id string
	err := q.db.QueryRow(ctx, `
		SELECT id::text FROM schedules
		WHERE id = $1 AND project_id = $2 AND next_fire_at = $3 AND paused_at IS NULL
		FOR SHARE`, fire.ScheduleID, projectID, fire.Seen).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrScheduleChanged
	}
	if err != nil {
		return fmt.Errorf("hold schedule: %w", err)
	}
	return nil
}

const dueScheduleColumns = `
	s.id::text, s.target_kind, s.target_id::text, s.project_id::text, s.name, s.cron,
	COALESCE(NULLIF(s.timezone, ''), (SELECT ps.timezone FROM project_settings ps WHERE ps.project_id = s.project_id), ''),
	s.overlap_policy, s.payload, s.next_fire_at, s.pending_since, s.attempts,
	EXISTS (SELECT 1 FROM projects p
	        WHERE p.id = s.project_id AND (p.deleted_at IS NOT NULL OR p.suspended_at IS NOT NULL)),
	statement_timestamp()`

// TakeDueSchedules returns up to limit due schedules, earliest first, and locks
// their rows for the transaction bound to ctx.
func (q *Queries) TakeDueSchedules(ctx context.Context, system SystemScope, limit int) (DueSchedules, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeDueSchedules")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return DueSchedules{}, fmt.Errorf("take due schedules: %w", err)
	}

	return q.takeSchedules(ctx, `
		SELECT id::text, project_id::text, target_kind FROM schedules
		WHERE next_fire_at <= statement_timestamp()
		ORDER BY next_fire_at, id
		LIMIT $1`, limit)
}

// TakeDueScheduleShard is TakeDueSchedules for the projects of one shard out of
// shards: a project always falls in the same shard, so workers that take
// different shards never fire for the same project, and so never wait for one
// another's admission lock.
func (q *Queries) TakeDueScheduleShard(ctx context.Context, system SystemScope, limit, shard, shards int) (DueSchedules, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeDueScheduleShard")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return DueSchedules{}, fmt.Errorf("take due schedules: %w", err)
	}
	if shards < 1 || shard < 0 || shard >= shards {
		return DueSchedules{}, fmt.Errorf("take due schedules: shard %d of %d", shard, shards)
	}

	return q.takeSchedules(ctx, `
		SELECT id::text, project_id::text, target_kind FROM schedules
		WHERE next_fire_at <= statement_timestamp()
		  AND (hashtextextended(project_id::text, 0) & 2147483647) % $2::bigint = $3::bigint
		ORDER BY next_fire_at, id
		LIMIT $1`, limit, shards, shard)
}

// TakeSchedules is TakeDueSchedules for the named schedules: those that are
// still due.
func (q *Queries) TakeSchedules(ctx context.Context, system SystemScope, keys []ScheduleKey) (DueSchedules, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeSchedules")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return DueSchedules{}, fmt.Errorf("take schedules: %w", err)
	}

	ids := lo.Map(keys, func(k ScheduleKey, _ int) string { return k.ID })
	return q.takeSchedules(ctx,
		`SELECT id::text, project_id::text, target_kind FROM schedules WHERE id = ANY($1::uuid[])`, ids)
}

// takeSchedulesSQL locks the picked schedules in the order of their ids, which is the order of every change that locks
// several, and keeps those that are still due under the lock (specs/rowclaim).
const takeSchedulesSQL = `
	SELECT ` + dueScheduleColumns + `
	FROM schedules s
	WHERE s.id = ANY($1::uuid[]) AND s.next_fire_at <= statement_timestamp()
	ORDER BY s.id
	FOR UPDATE OF s`

// lockCronAdmission takes the admission lock of every project with a job schedule among the picked ones, in key order,
// so two fire transactions cannot both see no active run or the same free quota. It comes before the rows are locked:
// a trigger that holds a project's admission lock can wait for a job or workflow whose editor waits for its schedules
// (specs/schedule-locks). A pipeline or workflow run is admitted in the transaction that creates it.
func (q *Queries) lockCronAdmission(ctx context.Context, picked []pickedSchedule) error {
	var projects []string
	for _, s := range picked {
		if s.Kind == ScheduleKindJob {
			projects = append(projects, s.ProjectID)
		}
	}
	if err := LockProjectsAdmission(ctx, q.db, projects); err != nil {
		return fmt.Errorf("acquire cron admission lock: %w", err)
	}
	return nil
}

// pickedSchedule is a schedule a take found, not locked yet. Its project and its kind never change.
type pickedSchedule struct {
	ID        string
	ProjectID string
	Kind      ScheduleKind
}

// takeSchedules runs pick, which reads pickedSchedule rows without a lock, and locks what it found.
func (q *Queries) takeSchedules(ctx context.Context, pick string, args ...any) (DueSchedules, error) {
	db := q.cronFireQueries(ctx)
	rows, err := db.db.Query(ctx, pick, args...)
	if err != nil {
		return DueSchedules{}, fmt.Errorf("pick schedules: %w", err)
	}
	picked, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pickedSchedule])
	if err != nil {
		return DueSchedules{}, fmt.Errorf("pick schedules: %w", err)
	}
	if len(picked) == 0 {
		return DueSchedules{}, nil
	}
	if err := db.lockCronAdmission(ctx, picked); err != nil {
		return DueSchedules{}, err
	}
	rows, err = db.db.Query(ctx, takeSchedulesSQL, lo.Map(picked, func(s pickedSchedule, _ int) string { return s.ID }))
	if err != nil {
		return DueSchedules{}, fmt.Errorf("take schedules: %w", err)
	}
	var due DueSchedules
	due.Schedules, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Schedule, error) {
		var s Schedule
		var payload []byte
		err := row.Scan(&s.Key.ID, &s.Key.Kind, &s.Key.TargetID, &s.ProjectID, &s.Name, &s.Cron, &s.Timezone, &s.OverlapPolicy,
			&payload, &s.NextFireAt, &s.PendingSince, &s.Attempts, &s.ProjectBlocked, &due.Now)
		s.Payload = payload
		return s, err
	})
	if err != nil {
		return DueSchedules{}, fmt.Errorf("take schedules: %w", err)
	}
	slices.SortFunc(due.Schedules, func(a, b Schedule) int {
		return cmp.Or(a.NextFireAt.Compare(b.NextFireAt), strings.Compare(a.Key.ID, b.Key.ID))
	})
	if err := db.attachScheduleTargets(ctx, due.Schedules); err != nil {
		return DueSchedules{}, err
	}
	return due, nil
}

// attachScheduleTargets reads the jobs, pipelines and workflows of the schedules, one statement for each kind.
//
//nolint:gocyclo,cyclop // The same read for each kind.
func (q *Queries) attachScheduleTargets(ctx context.Context, schedules []Schedule) error {
	ids := map[ScheduleKind][]string{}
	for i := range schedules {
		key := schedules[i].Key
		ids[key.Kind] = append(ids[key.Kind], key.TargetID)
	}
	jobs := map[string]*domain.Job{}
	if len(ids[ScheduleKindJob]) > 0 {
		found, err := q.queryCronJobs(ctx, "read scheduled jobs",
			`SELECT `+cronJobColumns+` FROM jobs WHERE id = ANY($1::uuid[])`, lo.Uniq(ids[ScheduleKindJob]))
		if err != nil {
			return err
		}
		for i := range found {
			jobs[found[i].ID] = &found[i]
		}
	}
	pipelines := map[string]*domain.Pipeline{}
	if len(ids[ScheduleKindPipeline]) > 0 {
		found, err := q.queryCronPipelines(ctx, "read scheduled pipelines",
			`SELECT `+cronPipelineColumns+` FROM pipelines w WHERE w.id = ANY($1::uuid[])`, lo.Uniq(ids[ScheduleKindPipeline]))
		if err != nil {
			return err
		}
		for i := range found {
			pipelines[found[i].ID] = &found[i]
		}
	}
	workflows, err := q.readScheduledWorkflows(ctx, lo.Uniq(ids[ScheduleKindWorkflow]))
	if err != nil {
		return err
	}
	for i := range schedules {
		s := &schedules[i]
		switch s.Key.Kind {
		case ScheduleKindJob:
			s.Job = jobs[s.Key.TargetID]
		case ScheduleKindPipeline:
			s.Pipeline = pipelines[s.Key.TargetID]
		case ScheduleKindWorkflow:
			s.Workflow = workflows[s.Key.TargetID]
		}
	}
	return nil
}

func (q *Queries) readScheduledWorkflows(ctx context.Context, ids []string) (map[string]*ScheduledWorkflow, error) {
	if len(ids) == 0 {
		return nil, nil //nolint:nilnil // A nil map answers every lookup with no workflow.
	}
	rows, err := q.db.Query(ctx, `
		SELECT w.id::text, w.project_id::text, w.enabled, w.archived_at IS NOT NULL,
			EXISTS (SELECT 1 FROM environments e WHERE e.id = w.environment_id AND e.archived_at IS NOT NULL), v.input_schema::text
		FROM workflows w
		LEFT JOIN workflow_versions v ON v.workflow_id = w.id AND v.id = w.current_version_id
		WHERE w.id = ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, fmt.Errorf("read scheduled workflows: %w", err)
	}
	found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*ScheduledWorkflow, error) {
		w := &ScheduledWorkflow{}
		var schema *string
		err := row.Scan(&w.ID, &w.ProjectID, &w.Enabled, &w.Archived, &w.EnvironmentArchived, &schema)
		if schema != nil {
			w.InputSchema = json.RawMessage(*schema)
		}
		return w, err
	})
	if err != nil {
		return nil, fmt.Errorf("read scheduled workflows: %w", err)
	}
	return lo.KeyBy(found, func(w *ScheduledWorkflow) string { return w.ID }), nil
}

// MoveSchedules writes where each schedule looks next, and the outcome of a decided time, in one statement. It locks
// the rows in the order of their ids.
func (q *Queries) MoveSchedules(ctx context.Context, moves []ScheduleMove) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MoveSchedules")
	defer span.End()

	if len(moves) == 0 {
		return nil
	}
	n := len(moves)
	ids, seen, next := make([]string, n), make([]time.Time, n), make([]time.Time, n)
	pending, attempts := make([]*time.Time, n), make([]int32, n)
	firedAt, refusedAt := make([]*time.Time, n), make([]*time.Time, n)
	runIDs, reasons := make([]*string, n), make([]*string, n)
	for i := range moves {
		move := &moves[i]
		ids[i], seen[i], next[i], pending[i] = move.Key.ID, move.Seen, move.Next, move.PendingSince
		attempts[i] = int32(min(move.Attempts, 1<<20)) //nolint:gosec,mnd // Capped far above any real attempt count.
		switch outcome := move.Outcome; {
		case outcome == nil:
		case outcome.RefusedReason != "":
			refusedAt[i], reasons[i] = &outcome.ScheduledAt, &outcome.RefusedReason
		default:
			firedAt[i], runIDs[i] = &outcome.ScheduledAt, lo.EmptyableToPtr(outcome.RunID)
		}
	}
	if _, err := q.cronFireQueries(ctx).db.Exec(ctx, `
		WITH held AS MATERIALIZED (
			SELECT id FROM schedules WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE
		)
		UPDATE schedules s
		SET next_fire_at = m.next_fire_at, pending_since = m.pending_since, attempts = m.attempts,
			last_fired_at = COALESCE(m.fired_at, s.last_fired_at),
			last_run_id = CASE WHEN m.fired_at IS NULL THEN s.last_run_id ELSE COALESCE(m.run_id, s.last_run_id) END,
			last_refused_at = COALESCE(m.refused_at, s.last_refused_at),
			last_refused_reason = COALESCE(m.refused_reason, s.last_refused_reason)
		FROM unnest($1::uuid[], $2::timestamptz[], $3::timestamptz[], $4::timestamptz[], $5::int[],
		            $6::timestamptz[], $7::uuid[], $8::timestamptz[], $9::text[])
		     AS m(id, seen, next_fire_at, pending_since, attempts, fired_at, run_id, refused_at, refused_reason)
		WHERE s.id = m.id AND s.next_fire_at = m.seen AND s.id IN (SELECT id FROM held)`,
		ids, seen, next, pending, attempts, firedAt, runIDs, refusedAt, reasons,
	); err != nil {
		return fmt.Errorf("move schedules: %w", err)
	}
	return nil
}

// NextScheduleDelay returns how long until the earliest schedule is due, by the
// database clock, and false when there is no schedule. A due one gives zero or
// less.
func (q *Queries) NextScheduleDelay(ctx context.Context) (time.Duration, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.NextScheduleDelay")
	defer span.End()

	var seconds float64
	err := q.cronFireQueries(ctx).db.QueryRow(ctx, `
		SELECT EXTRACT(EPOCH FROM (next_fire_at - statement_timestamp()))::float8
		FROM schedules
		ORDER BY next_fire_at
		LIMIT 1`).Scan(&seconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("next schedule delay: %w", err)
	}
	return time.Duration(seconds * float64(time.Second)), true, nil
}
