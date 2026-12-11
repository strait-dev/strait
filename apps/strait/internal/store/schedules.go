package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// A row of schedules says when the schedule leader looks at one job or workflow
// schedule next. Triggers on jobs and workflows keep the rows, so a schedule is
// armed in the transaction that changes its definition. Like the fire claims,
// the functions here join the transaction bound to ctx.

// ScheduleKind says what a schedule starts.
type ScheduleKind string

const (
	ScheduleKindJob      ScheduleKind = "job"
	ScheduleKindWorkflow ScheduleKind = "workflow"
)

// ScheduleKey names one schedule: the job or workflow that carries it.
type ScheduleKey struct {
	Kind     ScheduleKind
	TargetID string
}

// Schedule is a due row with the definition it fires.
type Schedule struct {
	Key       ScheduleKey
	ProjectID string
	// NextFireAt is when the row asked to be looked at.
	NextFireAt time.Time
	// PendingSince is set when a fire was put off, to the watermark it had.
	PendingSince *time.Time
	// Attempts counts the times in a row the fire was put off.
	Attempts int
	// ProjectBlocked marks a project that is suspended or deleted.
	ProjectBlocked bool
	// Job or Workflow is set to match Key.Kind. Both are nil when the
	// definition is gone. A missing time zone is filled from the project's.
	Job      *domain.Job
	Workflow *domain.Workflow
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
}

const dueScheduleColumns = `
	s.target_kind, s.target_id, s.project_id, s.next_fire_at, s.pending_since, s.attempts,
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
		SELECT `+dueScheduleColumns+`
		FROM schedules s
		WHERE s.next_fire_at <= statement_timestamp()
		ORDER BY s.next_fire_at, s.target_kind, s.target_id
		LIMIT $1
		FOR UPDATE OF s`, limit)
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
		SELECT `+dueScheduleColumns+`
		FROM schedules s
		WHERE s.next_fire_at <= statement_timestamp()
		  AND (hashtextextended(s.project_id::text, 0) & 2147483647) % $2::bigint = $3::bigint
		ORDER BY s.next_fire_at, s.target_kind, s.target_id
		LIMIT $1
		FOR UPDATE OF s`, limit, shards, shard)
}

// TakeSchedules is TakeDueSchedules for the named schedules: those that are
// still due.
func (q *Queries) TakeSchedules(ctx context.Context, system SystemScope, keys []ScheduleKey) (DueSchedules, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeSchedules")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return DueSchedules{}, fmt.Errorf("take schedules: %w", err)
	}

	kinds := lo.Map(keys, func(k ScheduleKey, _ int) string { return string(k.Kind) })
	ids := lo.Map(keys, func(k ScheduleKey, _ int) string { return k.TargetID })
	return q.takeSchedules(ctx, `
		SELECT `+dueScheduleColumns+`
		FROM schedules s
		JOIN unnest($1::text[], $2::uuid[]) AS k(kind, id) ON s.target_kind = k.kind AND s.target_id = k.id
		WHERE s.next_fire_at <= statement_timestamp()
		ORDER BY s.next_fire_at, s.target_kind, s.target_id
		FOR UPDATE OF s`, kinds, ids)
}

func (q *Queries) takeSchedules(ctx context.Context, query string, args ...any) (DueSchedules, error) {
	db := q.cronFireQueries(ctx)
	rows, err := db.db.Query(ctx, query, args...)
	if err != nil {
		return DueSchedules{}, fmt.Errorf("take schedules: %w", err)
	}
	var due DueSchedules
	due.Schedules, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Schedule, error) {
		var s Schedule
		err := row.Scan(&s.Key.Kind, &s.Key.TargetID, &s.ProjectID, &s.NextFireAt, &s.PendingSince,
			&s.Attempts, &s.ProjectBlocked, &due.Now)
		return s, err
	})
	if err != nil {
		return DueSchedules{}, fmt.Errorf("take schedules: %w", err)
	}
	if err := db.attachScheduleDefinitions(ctx, due.Schedules); err != nil {
		return DueSchedules{}, err
	}
	return due, nil
}

// attachScheduleDefinitions reads the jobs and workflows of the schedules, one
// statement each.
//
//nolint:gocognit // The same read and attach, once for jobs and once for workflows.
func (q *Queries) attachScheduleDefinitions(ctx context.Context, schedules []Schedule) error {
	var jobIDs, workflowIDs []string
	for _, s := range schedules {
		if s.Key.Kind == ScheduleKindWorkflow {
			workflowIDs = append(workflowIDs, s.Key.TargetID)
			continue
		}
		jobIDs = append(jobIDs, s.Key.TargetID)
	}

	jobs := map[string]*domain.Job{}
	if len(jobIDs) > 0 {
		found, err := q.queryCronJobs(ctx, "read scheduled jobs", `SELECT `+cronJobColumns+` FROM jobs WHERE id = ANY($1::uuid[])`, jobIDs)
		if err != nil {
			return err
		}
		for i := range found {
			jobs[found[i].ID] = &found[i]
		}
	}
	workflows := map[string]*domain.Workflow{}
	if len(workflowIDs) > 0 {
		found, err := q.queryCronWorkflows(ctx, "read scheduled workflows",
			`SELECT `+cronWorkflowColumns+` FROM workflows w WHERE w.id = ANY($1::uuid[])`, workflowIDs)
		if err != nil {
			return err
		}
		for i := range found {
			workflows[found[i].ID] = &found[i]
		}
	}

	for i := range schedules {
		switch schedules[i].Key.Kind {
		case ScheduleKindWorkflow:
			schedules[i].Workflow = workflows[schedules[i].Key.TargetID]
		default:
			schedules[i].Job = jobs[schedules[i].Key.TargetID]
		}
	}
	return nil
}

// MoveSchedules writes where each schedule looks next, in one statement.
func (q *Queries) MoveSchedules(ctx context.Context, moves []ScheduleMove) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MoveSchedules")
	defer span.End()

	if len(moves) == 0 {
		return nil
	}
	kinds := make([]string, len(moves))
	ids := make([]string, len(moves))
	seen := make([]time.Time, len(moves))
	next := make([]time.Time, len(moves))
	pending := make([]*time.Time, len(moves))
	attempts := make([]int32, len(moves))
	for i, move := range moves {
		kinds[i], ids[i] = string(move.Key.Kind), move.Key.TargetID
		seen[i], next[i], pending[i] = move.Seen, move.Next, move.PendingSince
		attempts[i] = int32(min(move.Attempts, 1<<20)) //nolint:gosec,mnd // Capped far above any real attempt count.
	}
	if _, err := q.cronFireQueries(ctx).db.Exec(ctx, `
		UPDATE schedules s
		SET next_fire_at = m.next_fire_at, pending_since = m.pending_since, attempts = m.attempts
		FROM unnest($1::text[], $2::uuid[], $3::timestamptz[], $4::timestamptz[], $5::timestamptz[], $6::int[])
		     AS m(kind, id, seen, next_fire_at, pending_since, attempts)
		WHERE s.target_kind = m.kind AND s.target_id = m.id AND s.next_fire_at = m.seen`,
		kinds, ids, seen, next, pending, attempts,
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
