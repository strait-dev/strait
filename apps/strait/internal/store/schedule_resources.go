package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// The schedules of a project as its callers see them. The schedule leader reads and moves the same rows in
// schedules.go. A write here is one transaction, and a fire under way either committed its run before that
// transaction or creates none after it (specs/schedule-edits).

var (
	// ErrScheduleNotFound is a schedule the scope does not reach.
	ErrScheduleNotFound = errors.New("schedule not found")
	// ErrScheduleTargetNotFound is a job, pipeline or workflow the scope does not reach.
	ErrScheduleTargetNotFound = errors.New("schedule target not found")
	// ErrScheduleNameTaken is a target that has another schedule with the name.
	ErrScheduleNameTaken = errors.New("the target already has a schedule with this name")
	// ErrScheduleLimit is a target that has domain.MaxSchedulesPerTarget schedules.
	ErrScheduleLimit = errors.New("the target has too many schedules")
)

// ScheduleNever is the next time of a schedule that does not fire: it is paused, or its expression has no time left.
var ScheduleNever = time.Date(9999, time.January, 1, 0, 0, 0, 0, time.UTC)

// scheduleTargetNameIndex is the unique index on the name of a schedule within its target.
const scheduleTargetNameIndex = "idx_schedules_target_name"

const scheduleResourceColumns = `s.id::text, s.project_id::text, COALESCE(s.environment_id::text, ''), s.target_kind, s.target_id::text,
	s.name, s.cron, COALESCE(s.timezone, ''), s.overlap_policy, s.payload, s.paused_at, COALESCE(s.pause_reason, ''),
	COALESCE(s.created_by, ''), s.created_at, s.updated_at, s.next_fire_at, s.last_fired_at, COALESCE(s.last_run_id::text, ''),
	s.last_refused_at, COALESCE(s.last_refused_reason, ''), s.pending_since IS NOT NULL,
	COALESCE(NULLIF(s.timezone, ''), (SELECT ps.timezone FROM project_settings ps WHERE ps.project_id = s.project_id), '')`

func scanScheduleResource(row scanTarget) (*domain.Schedule, error) {
	var (
		s        domain.Schedule
		payload  []byte
		next     time.Time
		pending  bool
		timezone string
	)
	if err := row.Scan(&s.ID, &s.ProjectID, &s.EnvironmentID, &s.TargetKind, &s.TargetID, &s.Name, &s.Cron, &s.Timezone,
		&s.OverlapPolicy, &payload, &s.PausedAt, &s.PauseReason, &s.CreatedBy, &s.CreatedAt, &s.UpdatedAt, &next,
		&s.LastFiredAt, &s.LastRunID, &s.LastRefusedAt, &s.LastRefusedReason, &pending, &timezone); err != nil {
		return nil, err
	}
	s.Payload = payload
	if !pending {
		next = firstFireFrom(s.Cron, timezone, next)
	}
	if next.Before(ScheduleNever) {
		s.NextFireAt = &next
	}
	return &s, nil
}

// firstFireFrom returns the first time of the expression at or after from. A write that makes a schedule start over
// stores the moment of the write, and the leader moves it to a time of the expression when it looks at it. Until then
// the moment is no time the schedule fires at.
func firstFireFrom(cron, timezone string, from time.Time) time.Time {
	if !from.Before(ScheduleNever) {
		return from
	}
	schedule, err := domain.CronSchedule(cron, timezone)
	if err != nil {
		return from
	}
	first := schedule.Next(from.Add(-time.Nanosecond))
	if first.IsZero() {
		return ScheduleNever
	}
	return first.UTC()
}

// scheduleTarget is what a schedule takes from its job, pipeline or workflow.
type scheduleTarget struct {
	environmentID string
	// schema is nil for a target that takes any payload.
	schema json.RawMessage
}

// lockScheduleTarget reads the target of a schedule of the scope. Its row lock holds back a delete of the target, and
// makes the creates of schedules for one target wait for each other. It lets runs start.
func (q *Queries) lockScheduleTarget(ctx context.Context, projectID, environmentID string, kind domain.ScheduleTargetKind, id string) (scheduleTarget, error) {
	args := sqlArgs{id, projectID}
	var query string
	switch kind {
	case domain.ScheduleTargetJob:
		query = `SELECT COALESCE(t.environment_id::text, ''), t.payload_schema::text FROM jobs t`
	case domain.ScheduleTargetPipeline:
		query = `SELECT COALESCE(t.environment_id::text, ''), NULL::text FROM pipelines t`
	case domain.ScheduleTargetWorkflow:
		query = `SELECT COALESCE(t.environment_id::text, ''),
			(SELECT v.input_schema::text FROM workflow_versions v WHERE v.workflow_id = t.id AND v.id = t.current_version_id)
			FROM workflows t`
	default:
		return scheduleTarget{}, domain.ErrScheduleTargetKind
	}
	query += ` WHERE t.id = $1 AND t.project_id = $2` + inEnvironment(&args, "t.environment_id", environmentID) +
		` AND ` + liveProject("$2") + ` FOR NO KEY UPDATE OF t`
	var (
		target scheduleTarget
		schema *string
	)
	err := q.db.QueryRow(ctx, query, args...).Scan(&target.environmentID, &schema)
	if errors.Is(err, pgx.ErrNoRows) {
		return scheduleTarget{}, ErrScheduleTargetNotFound
	}
	if err != nil {
		return scheduleTarget{}, fmt.Errorf("read schedule target: %w", err)
	}
	if schema != nil {
		target.schema = json.RawMessage(*schema)
	}
	return target, nil
}

// checkScheduleAgainstProject holds a cron expression to the shortest interval the project allows.
func (q *Queries) checkScheduleAgainstProject(ctx context.Context, projectID, cron string) error {
	var seconds int
	err := q.db.QueryRow(ctx, `SELECT COALESCE(min_schedule_interval_secs, 0) FROM project_settings WHERE project_id = $1`, projectID).Scan(&seconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read shortest schedule interval: %w", err)
	}
	if seconds <= domain.DefaultMinScheduleIntervalSecs {
		return nil
	}
	return domain.CheckScheduleInterval(cron, time.Duration(seconds)*time.Second)
}

func (q *Queries) countSchedulesOfTarget(ctx context.Context, projectID string, kind domain.ScheduleTargetKind, targetID string) (int, error) {
	var count int
	if err := q.db.QueryRow(ctx, `SELECT count(*) FROM schedules WHERE project_id = $1 AND target_kind = $2 AND target_id = $3`,
		projectID, kind, targetID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count schedules of target: %w", err)
	}
	return count, nil
}

func scheduleWriteError(err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok &&
		pgErr.Code == sqlStateUniqueViolation && pgErr.ConstraintName == scheduleTargetNameIndex {
		return refusedAs(ErrScheduleNameTaken, err)
	}
	return err
}

// CreateSchedule stores a schedule for the target it names, in the environment of that target, and fills in its id,
// environment and times. An empty overlap policy is allow. A schedule made now fires from the next time of its
// expression on. The errors are ErrScheduleTargetNotFound, ErrScheduleNameTaken, ErrScheduleLimit and those of
// domain.CheckSchedule, domain.CheckSchedulePayload and domain.CheckScheduleInterval.
func (q *Queries) CreateSchedule(ctx context.Context, scope TenantScope, schedule *domain.Schedule) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateSchedule")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create schedule: %w", err)
	}
	created := *schedule
	if err := checkStamp(keyProjectID, created.ProjectID, projectID); err != nil {
		return fmt.Errorf("create schedule: %w", err)
	}
	if created.OverlapPolicy == "" {
		created.OverlapPolicy = domain.OverlapPolicyAllow
	}
	if err := domain.CheckSchedule(&created); err != nil {
		return fmt.Errorf("create schedule: %w", err)
	}
	var stored *domain.Schedule
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		target, err := q.lockScheduleTarget(ctx, projectID, environmentID, created.TargetKind, created.TargetID)
		if err != nil {
			return err
		}
		if err := domain.CheckSchedulePayload(created.TargetKind, target.schema, created.Payload); err != nil {
			return err
		}
		if err := q.checkScheduleAgainstProject(ctx, projectID, created.Cron); err != nil {
			return err
		}
		// A statement after the lock, so it sees the schedule of a create that held the target before.
		count, err := q.countSchedulesOfTarget(ctx, projectID, created.TargetKind, created.TargetID)
		if err != nil {
			return err
		}
		if count >= domain.MaxSchedulesPerTarget {
			return ErrScheduleLimit
		}
		stored, err = scanScheduleResource(q.db.QueryRow(ctx, `
			INSERT INTO schedules AS s (project_id, environment_id, target_kind, target_id, name, cron, timezone, overlap_policy,
				payload, created_by, next_fire_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now())
			RETURNING `+scheduleResourceColumns,
			projectID, dbscan.NilIfEmptyString(target.environmentID), created.TargetKind, created.TargetID, created.Name, created.Cron,
			dbscan.NilIfEmptyString(created.Timezone), created.OverlapPolicy, dbscan.NilIfEmptyRawMessage(created.Payload),
			dbscan.NilIfEmptyString(created.CreatedBy)))
		return scheduleWriteError(err)
	})
	if err != nil {
		return fmt.Errorf("create schedule: %w", err)
	}
	*schedule = *stored //nolint:nilaway // A change that returns no error ran its function, which sets it.
	return nil
}

// GetSchedule returns a schedule of the scope, or ErrScheduleNotFound.
func (q *Queries) GetSchedule(ctx context.Context, scope TenantScope, id string) (*domain.Schedule, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetSchedule")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get schedule: %w", err)
	}
	schedule, err := q.getScheduleRow(ctx, projectID, environmentID, id, "")
	if err != nil {
		return nil, fmt.Errorf("get schedule: %w", err)
	}
	return schedule, nil
}

func (q *Queries) getScheduleRow(ctx context.Context, projectID, environmentID, id, lock string) (*domain.Schedule, error) {
	args := sqlArgs{id, projectID}
	schedule, err := scanScheduleResource(q.db.QueryRow(ctx, `SELECT `+scheduleResourceColumns+` FROM schedules s
		WHERE s.id = $1 AND s.project_id = $2`+inEnvironment(&args, "s.environment_id", environmentID)+
		` AND `+liveProject("$2")+lock, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrScheduleNotFound
	}
	return schedule, err
}

// ScheduleFilter selects the schedules of a list. The zero value selects all of the scope.
type ScheduleFilter struct {
	TargetKind domain.ScheduleTargetKind
	TargetID   string
}

// ListSchedules lists the schedules of the scope, newest first.
func (q *Queries) ListSchedules(ctx context.Context, scope TenantScope, filter ScheduleFilter, limit int, cursor *domain.PageCursor) ([]domain.Schedule, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListSchedules")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	args := sqlArgs{projectID}
	query := `SELECT ` + scheduleResourceColumns + ` FROM schedules s WHERE s.project_id = $1 AND ` + liveProject("$1") +
		inEnvironment(&args, "s.environment_id", environmentID)
	if filter.TargetKind != "" {
		query += ` AND s.target_kind = ` + args.add(filter.TargetKind)
	}
	if filter.TargetID != "" {
		query += ` AND s.target_id = ` + args.add(filter.TargetID)
	}
	query += keysetAfter(&args, cursor, "s.created_at", "s.id", newestFirst) +
		keysetOrder("s.created_at", "s.id", newestFirst) + ` LIMIT ` + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	schedules, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Schedule, error) {
		schedule, err := scanScheduleResource(row)
		if err != nil {
			return domain.Schedule{}, err
		}
		return *schedule, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	return schedules, nil
}

// changeSchedule runs write on a schedule of the project whose row it holds, and returns what write returns. The
// caller binds the project.
func (q *Queries) changeSchedule(ctx context.Context, projectID, environmentID, id string,
	write func(ctx context.Context, q *Queries, current *domain.Schedule, target scheduleTarget) (*domain.Schedule, error),
) (*domain.Schedule, error) {
	var changed *domain.Schedule
	err := q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		// The target is locked before the schedule, as a change of the target locks them.
		seen, err := q.getScheduleRow(ctx, projectID, environmentID, id, "")
		if err != nil {
			return err
		}
		target, err := q.lockScheduleTarget(ctx, projectID, environmentID, seen.TargetKind, seen.TargetID)
		if errors.Is(err, ErrScheduleTargetNotFound) {
			// The target was deleted since, and its schedules with it.
			return ErrScheduleNotFound
		}
		if err != nil {
			return err
		}
		current, err := q.getScheduleRow(ctx, projectID, environmentID, id, " FOR UPDATE OF s")
		if err != nil {
			return err
		}
		changed, err = write(ctx, q, current, target)
		return err
	})
	return changed, err
}

// UpdateSchedule changes a schedule of the scope and returns it as stored. A new expression or time zone counts from
// now: a time of the old one that has not fired is dropped. Any other change leaves the next time alone. The errors
// are ErrScheduleNotFound, ErrScheduleNameTaken and the checks of CreateSchedule.
func (q *Queries) UpdateSchedule(ctx context.Context, scope TenantScope, id string, change domain.ScheduleChange) (*domain.Schedule, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateSchedule")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("update schedule: %w", err)
	}
	updated, err := q.changeSchedule(ctx, projectID, environmentID, id, func(ctx context.Context, q *Queries, current *domain.Schedule, target scheduleTarget) (*domain.Schedule, error) {
		next := *current
		change.Apply(&next)
		if err := domain.CheckSchedule(&next); err != nil {
			return nil, err
		}
		if change.Payload != nil {
			if err := domain.CheckSchedulePayload(next.TargetKind, target.schema, next.Payload); err != nil {
				return nil, err
			}
		}
		if next.Cron != current.Cron {
			if err := q.checkScheduleAgainstProject(ctx, current.ProjectID, next.Cron); err != nil {
				return nil, err
			}
		}
		arms := next.Cron != current.Cron || next.Timezone != current.Timezone
		stored, err := scanScheduleResource(q.db.QueryRow(ctx, `
			UPDATE schedules s
			SET name = $3, cron = $4, timezone = $5, overlap_policy = $6, payload = $7, updated_at = now(),
				next_fire_at = CASE WHEN $8 AND s.paused_at IS NULL THEN now() ELSE s.next_fire_at END,
				pending_since = CASE WHEN $8 THEN NULL ELSE s.pending_since END,
				attempts = CASE WHEN $8 THEN 0 ELSE s.attempts END
			WHERE s.id = $1 AND s.project_id = $2
			RETURNING `+scheduleResourceColumns,
			id, current.ProjectID, next.Name, next.Cron, dbscan.NilIfEmptyString(next.Timezone), next.OverlapPolicy,
			dbscan.NilIfEmptyRawMessage(next.Payload), arms))
		return stored, scheduleWriteError(err)
	})
	if err != nil {
		return nil, fmt.Errorf("update schedule: %w", err)
	}
	return updated, nil
}

// PauseSchedule stops a schedule of the scope and returns it. No run of it is created after the answer. A schedule
// that is paused keeps the time of its pause and takes the new reason.
func (q *Queries) PauseSchedule(ctx context.Context, scope TenantScope, id, reason string) (*domain.Schedule, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PauseSchedule")
	defer span.End()

	if utf8.RuneCountInString(reason) > domain.MaxSchedulePauseReasonLength {
		return nil, fmt.Errorf("pause schedule: %w", domain.ErrSchedulePauseReason)
	}
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("pause schedule: %w", err)
	}
	paused, err := q.changeSchedule(ctx, projectID, environmentID, id, func(ctx context.Context, q *Queries, current *domain.Schedule, _ scheduleTarget) (*domain.Schedule, error) {
		return scanScheduleResource(q.db.QueryRow(ctx, `
			UPDATE schedules s
			SET paused_at = COALESCE(s.paused_at, now()), pause_reason = $3, updated_at = now(),
				next_fire_at = $4, pending_since = NULL, attempts = 0
			WHERE s.id = $1 AND s.project_id = $2
			RETURNING `+scheduleResourceColumns, id, current.ProjectID, dbscan.NilIfEmptyString(reason), ScheduleNever))
	})
	if err != nil {
		return nil, fmt.Errorf("pause schedule: %w", err)
	}
	return paused, nil
}

// ResumeSchedule lets a paused schedule of the scope fire again, from the next time of its expression on: the times of
// the pause are not made up for. A schedule that is not paused is returned as it is.
func (q *Queries) ResumeSchedule(ctx context.Context, scope TenantScope, id string) (*domain.Schedule, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResumeSchedule")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("resume schedule: %w", err)
	}
	resumed, err := q.changeSchedule(ctx, projectID, environmentID, id, func(ctx context.Context, q *Queries, current *domain.Schedule, _ scheduleTarget) (*domain.Schedule, error) {
		if current.PausedAt == nil {
			return current, nil
		}
		return scanScheduleResource(q.db.QueryRow(ctx, `
			UPDATE schedules s
			SET paused_at = NULL, pause_reason = NULL, updated_at = now(), next_fire_at = now(), pending_since = NULL, attempts = 0
			WHERE s.id = $1 AND s.project_id = $2
			RETURNING `+scheduleResourceColumns, id, current.ProjectID))
	})
	if err != nil {
		return nil, fmt.Errorf("resume schedule: %w", err)
	}
	return resumed, nil
}

// DeleteSchedule deletes a schedule of the scope. No run of it is created after the answer. Its runs stay and go on
// naming it.
func (q *Queries) DeleteSchedule(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteSchedule")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete schedule: %w", err)
	}
	if _, err := q.changeSchedule(ctx, projectID, environmentID, id, func(ctx context.Context, q *Queries, current *domain.Schedule, _ scheduleTarget) (*domain.Schedule, error) {
		_, err := q.db.Exec(ctx, `DELETE FROM schedules WHERE id = $1 AND project_id = $2`, id, current.ProjectID)
		return nil, err
	}); err != nil {
		return fmt.Errorf("delete schedule: %w", err)
	}
	return nil
}
