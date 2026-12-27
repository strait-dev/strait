package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

func (q *Queries) CreateJobGroup(ctx context.Context, scope ProjectScope, group *domain.JobGroup) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobGroup")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create job group: %w", err)
	}

	if err := scope.Stamp(&group.ProjectID); err != nil {
		return fmt.Errorf("create job group: %w", err)
	}

	if group.ID == "" {
		group.ID = domain.NewIDString()
	}

	query := `
		INSERT INTO job_groups (id, project_id, name, slug, description)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING created_at, updated_at`

	err = q.changeConfig(ctx, group.ProjectID, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(
			ctx,
			query,
			group.ID,
			group.ProjectID,
			group.Name,
			group.Slug,
			dbscan.NilIfEmptyString(group.Description),
		).Scan(&group.CreatedAt, &group.UpdatedAt)
	})
	if err != nil {
		return fmt.Errorf("create job group: %w", err)
	}

	return nil
}

func (q *Queries) GetJobGroup(ctx context.Context, scope ProjectScope, id string) (*domain.JobGroup, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobGroup")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job group: %w", err)
	}

	query := `
		SELECT id, project_id, name, slug, description, created_at, updated_at
		FROM job_groups
		WHERE id = $1 AND project_id = $2 AND ` + liveProject("$2")

	group, err := scanJobGroup(q.db.QueryRow(ctx, query, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobGroupNotFound
		}
		return nil, fmt.Errorf("get job group: %w", err)
	}

	return group, nil
}

func (q *Queries) ListJobGroups(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.JobGroup, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobGroups")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list job groups: %w", err)
	}

	query := `
		SELECT id, project_id, name, slug, description, created_at, updated_at
		FROM job_groups
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list job groups: %w", err)
	}
	defer rows.Close()

	groups := make([]domain.JobGroup, 0, limit)
	for rows.Next() {
		group, scanErr := scanJobGroup(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list job groups scan: %w", scanErr)
		}
		groups = append(groups, *group)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list job groups rows: %w", err)
	}

	return groups, nil
}

// UpdateJobGroup writes the settings of group. It returns ErrRowChanged when the group was changed after
// it was read.
func (q *Queries) UpdateJobGroup(ctx context.Context, scope ProjectScope, group *domain.JobGroup) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateJobGroup")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update job group: %w", err)
	}
	if err := checkStamp(keyProjectID, group.ProjectID, projectID); err != nil {
		return fmt.Errorf("update job group: %w", err)
	}

	query := `
		UPDATE job_groups
		SET name = $1,
		    slug = $2,
		    description = $3,
		    updated_at = NOW()
		WHERE id = $4 AND project_id = $5 AND ` + liveProject("$5") + ` AND updated_at = $6
		RETURNING updated_at`

	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(
			ctx,
			query,
			group.Name,
			group.Slug,
			dbscan.NilIfEmptyString(group.Description),
			group.ID,
			projectID,
			group.UpdatedAt,
		).Scan(&group.UpdatedAt)
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// The group is gone, or it was changed meanwhile.
			if _, err := q.GetJobGroup(ctx, scope, group.ID); err != nil {
				return err
			}
			return ErrRowChanged
		}
		return fmt.Errorf("update job group: %w", err)
	}

	return nil
}

func (q *Queries) DeleteJobGroup(ctx context.Context, scope ProjectScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJobGroup")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete job group: %w", err)
	}

	// Nothing is touched unless the group is in scope. Once it is, every job
	// that points at it lets go, so the foreign key never blocks the delete.
	query := `WITH target AS (
		SELECT id FROM job_groups WHERE id = $1 AND project_id = $2 AND ` + liveProject("$2") + `
	), nullify AS (
		UPDATE jobs SET group_id = NULL, updated_at = NOW() WHERE group_id IN (SELECT id FROM target)
	)
	DELETE FROM job_groups WHERE id IN (SELECT id FROM target)`
	return q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		tag, err := q.db.Exec(ctx, query, id, projectID)
		if err != nil {
			return fmt.Errorf("delete job group: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrJobGroupNotFound
		}
		return nil
	})
}

// ListJobsByGroup returns the scope's jobs in one of the scope's groups. A
// group of another project has none.
func (q *Queries) ListJobsByGroup(ctx context.Context, scope ProjectScope, groupID string, limit int, cursor *domain.PageCursor) ([]domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobsByGroup")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list jobs by group: %w", err)
	}

	query := `
		SELECT id, project_id, group_id, name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, run_window_cron, timezone,
		       rate_limit_max, rate_limit_window_secs, dedup_window_secs,
		       enabled, webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at,
		       max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema, debounce_window_secs, batch_window_secs, batch_max_size,
		       dispatch_mode, preferred_regions, queue_name,
		       paused, paused_at, pause_reason, endpoint_signing_secret, cache_version, retry_policy, run_timeout_secs
		FROM jobs
		WHERE group_id = $1
		  AND project_id = $2
		  AND EXISTS (SELECT 1 FROM job_groups g WHERE g.id = jobs.group_id AND g.project_id = $2)
		  AND ` + liveProject("$2")

	args := sqlArgs{groupID, projectID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list jobs by group: %w", err)
	}
	return collectList(rows, "list jobs by group", limit, scanJob)
}

// groupPauseReason marks the jobs that a pause of their group stopped, so a resume of the group starts only those.
const groupPauseReason = "group pause"

// PauseJobsByGroup pauses the jobs of the group that run. A job that is paused already keeps its reason.
func (q *Queries) PauseJobsByGroup(ctx context.Context, scope ProjectScope, groupID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PauseJobsByGroup")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("pause jobs by group: %w", err)
	}

	if _, err := q.GetJobGroup(ctx, scope, groupID); err != nil {
		return err
	}

	query := `
		UPDATE jobs
		SET paused = TRUE,
		    paused_at = NOW(),
		    pause_reason = $3,
		    updated_at = NOW()
		WHERE group_id = $1
		  AND project_id = $2
		  AND paused IS DISTINCT FROM TRUE`
	if _, err := q.db.Exec(ctx, query, groupID, scope.ProjectID(), groupPauseReason); err != nil {
		return fmt.Errorf("pause jobs by group: %w", err)
	}

	return nil
}

// ResumeJobsByGroup resumes the jobs that a pause of the group stopped. A job paused on its own stays paused.
func (q *Queries) ResumeJobsByGroup(ctx context.Context, scope ProjectScope, groupID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResumeJobsByGroup")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("resume jobs by group: %w", err)
	}

	if _, err := q.GetJobGroup(ctx, scope, groupID); err != nil {
		return err
	}

	query := `
		UPDATE jobs
		SET paused = FALSE,
		    paused_at = NULL,
		    pause_reason = NULL,
		    updated_at = NOW()
		WHERE group_id = $1
		  AND project_id = $2
		  AND paused
		  AND pause_reason = $3`
	if _, err := q.db.Exec(ctx, query, groupID, scope.ProjectID(), groupPauseReason); err != nil {
		return fmt.Errorf("resume jobs by group: %w", err)
	}

	return nil
}

func (q *Queries) GetJobGroupStats(ctx context.Context, scope ProjectScope, groupID string) (*JobGroupStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobGroupStats")
	defer span.End()

	if _, err := q.GetJobGroup(ctx, scope, groupID); err != nil {
		return nil, err
	}

	// run-kinds: job. The statement names the job.
	query := `
		SELECT jr.state, COUNT(*)
		FROM runs jr
		JOIN jobs j ON j.id = jr.definition_id
		WHERE j.group_id = $1
		  AND j.project_id = $2
		  AND jr.project_id = $2
		GROUP BY jr.state`

	rows, err := q.db.Query(ctx, query, groupID, scope.ProjectID())
	if err != nil {
		return nil, fmt.Errorf("get job group stats: %w", err)
	}
	defer rows.Close()

	stats := &JobGroupStats{GroupID: groupID, RunCounts: make(map[string]int)}
	for rows.Next() {
		var status string
		var count int
		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("get job group stats scan: %w", err)
		}
		stats.RunCounts[status] = count
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get job group stats rows: %w", err)
	}

	return stats, nil
}

func scanJobGroup(scanner scanTarget) (*domain.JobGroup, error) {
	var group domain.JobGroup
	var description *string

	err := scanner.Scan(
		&group.ID,
		&group.ProjectID,
		&group.Name,
		&group.Slug,
		&description,
		&group.CreatedAt,
		&group.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	if description != nil {
		group.Description = *description
	}

	return &group, nil
}
