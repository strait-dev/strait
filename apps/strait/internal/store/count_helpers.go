package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
)

// CountCronJobsByOrg counts the schedules of every live project of the org: those made for a job, pipeline or
// workflow, the default schedule that a cron on a job or pipeline makes, and paused ones. The count spans the
// projects whatever project the caller is held to: a limit that saw only the caller's project could be taken again
// by each of the others.
func (q *Queries) CountCronJobsByOrg(ctx context.Context, orgID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountCronJobsByOrg")
	defer span.End()

	var count int
	err := q.acrossOrganization(ctx, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(ctx, `
		SELECT COUNT(*) FROM schedules
		WHERE project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
	`, orgID).Scan(&count)
	})
	if err != nil {
		return 0, fmt.Errorf("count cron schedules by org: %w", err)
	}
	return count, nil
}

// CountEnvironmentsByOrg counts environments across all active projects in an org.
func (q *Queries) CountEnvironmentsByOrg(ctx context.Context, orgID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountEnvironmentsByOrg")
	defer span.End()

	var count int
	err := q.acrossOrganization(ctx, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM environments
		WHERE project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
	`, orgID).Scan(&count)
	})
	if err != nil {
		return 0, fmt.Errorf("count environments by org: %w", err)
	}
	return count, nil
}

// CountEnvironmentsByProject counts environments belonging to a project.
func (q *Queries) CountEnvironmentsByProject(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountEnvironmentsByProject")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM environments
		WHERE project_id = $1
	`, projectID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count environments by project: %w", err)
	}
	return count, nil
}

// DeactivateExcessEnvironments marks excess environments as deleted for an org.
// Keeps the most recently created environments up to the limit, deactivating the oldest.
func (q *Queries) DeactivateExcessEnvironments(ctx context.Context, orgID string, maxEnvironments int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeactivateExcessEnvironments")
	defer span.End()

	// ORDER BY created_at DESC keeps the newest environments (first N rows after OFFSET
	// are skipped). The subquery returns oldest environments beyond the limit.
	var result pgconn.CommandTag
	err := q.lowerOrganization(ctx, orgID, func(ctx context.Context, q *Queries) error {
		var err error
		result, err = q.db.Exec(ctx, `
		DELETE FROM environments
		WHERE id IN (
			SELECT e.id FROM environments e
			WHERE e.project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
			  AND e.is_standard = false
			ORDER BY e.created_at DESC
			OFFSET $2
		)
	`, orgID, maxEnvironments)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("deactivate excess environments: %w", err)
	}
	return result.RowsAffected(), nil
}

// DeactivateExcessCronJobs deletes the schedules of an org beyond maxSchedules and returns their ids. It keeps those
// that were changed last. The default schedule of a job or pipeline has the id of its target and goes with the cron on it.
func (q *Queries) DeactivateExcessCronJobs(ctx context.Context, orgID string, maxSchedules int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeactivateExcessCronJobs")
	defer span.End()

	var ids []string
	err := q.lowerOrganization(ctx, orgID, func(ctx context.Context, q *Queries) error {
		var err error
		ids, err = q.deleteExcessSchedules(ctx, orgID, maxSchedules)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("deactivate excess cron schedules: %w", err)
	}
	return ids, nil
}

// deleteExcessSchedules locks every target and then the schedules, as each edit of one does (specs/schedule-locks).
func (q *Queries) deleteExcessSchedules(ctx context.Context, orgID string, maxSchedules int) ([]string, error) {
	rows, err := q.db.Query(ctx, `
		SELECT id::text FROM schedules
		WHERE project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
		ORDER BY updated_at DESC, id DESC
		OFFSET $2`, orgID, maxSchedules)
	if err != nil {
		return nil, fmt.Errorf("list excess schedules: %w", err)
	}
	excess, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(excess) == 0 {
		return nil, err
	}
	for _, table := range []string{"jobs", "pipelines", "workflows"} {
		if _, err := q.db.Exec(ctx, `
			SELECT 1 FROM `+table+`
			WHERE id IN (SELECT target_id FROM schedules WHERE id = ANY($1::uuid[]))
			ORDER BY id FOR NO KEY UPDATE`, excess); err != nil {
			return nil, fmt.Errorf("lock %s of excess schedules: %w", table, err)
		}
	}
	if _, err := q.db.Exec(ctx, `SELECT 1 FROM schedules WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`, excess); err != nil {
		return nil, fmt.Errorf("lock excess schedules: %w", err)
	}
	for _, table := range []string{"jobs", "pipelines"} {
		if _, err := q.db.Exec(ctx, `
			UPDATE `+table+` SET cron = '', updated_at = NOW()
			WHERE id = ANY($1::uuid[]) AND COALESCE(cron, '') <> ''`, excess); err != nil {
			return nil, fmt.Errorf("clear cron of %s: %w", table, err)
		}
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM schedules WHERE id = ANY($1::uuid[])`, excess); err != nil {
		return nil, fmt.Errorf("delete excess schedules: %w", err)
	}
	return excess, nil
}

// DeactivateExcessWebhookSubscriptions deactivates webhook subscriptions beyond
// the given limit for an org. Keeps the most recently created ones.
func (q *Queries) DeactivateExcessWebhookSubscriptions(ctx context.Context, orgID string, maxEndpoints int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeactivateExcessWebhookSubscriptions")
	defer span.End()

	var result pgconn.CommandTag
	err := q.lowerOrganization(ctx, orgID, func(ctx context.Context, q *Queries) error {
		var err error
		result, err = q.db.Exec(ctx, `
		UPDATE webhook_subscriptions SET active = false
		WHERE id IN (
			SELECT ws.id FROM webhook_subscriptions ws
			WHERE ws.project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
			  AND ws.active = true
			ORDER BY ws.created_at DESC, ws.id DESC
			OFFSET $2
		)
	`, orgID, maxEndpoints)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("deactivate excess webhook subscriptions: %w", err)
	}
	return result.RowsAffected(), nil
}

// CountWebhookSubscriptionsByOrg counts active webhook subscriptions across all projects in an org.
func (q *Queries) CountWebhookSubscriptionsByOrg(ctx context.Context, orgID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountWebhookSubscriptionsByOrg")
	defer span.End()

	return q.countWebhookSubscriptionsByOrgIgnoringProjectRLS(ctx, orgID)
}

// CountLogDrainsByOrg counts log drains across all active projects in an org.
func (q *Queries) CountLogDrainsByOrg(ctx context.Context, orgID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountLogDrainsByOrg")
	defer span.End()

	var count int
	err := q.acrossOrganization(ctx, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM log_drains
		WHERE project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
	`, orgID).Scan(&count)
	})
	if err != nil {
		return 0, fmt.Errorf("count log drains by org: %w", err)
	}
	return count, nil
}

// CountNotificationChannelsByProject counts notification channels for a project.
func (q *Queries) CountNotificationChannelsByProject(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountNotificationChannelsByProject")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM notification_channels
		WHERE project_id = $1
	`, projectID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count notification channels by project: %w", err)
	}
	return count, nil
}

// DeactivateExcessLogDrains disables log drains beyond the given org-wide limit.
// Keeps the most recently created drains and disables the oldest excess ones.
func (q *Queries) DeactivateExcessLogDrains(ctx context.Context, orgID string, maxDrains int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeactivateExcessLogDrains")
	defer span.End()

	result, err := q.db.Exec(ctx, `
		UPDATE log_drains SET enabled = false, updated_at = NOW()
		WHERE id IN (
			SELECT ld.id FROM log_drains ld
			WHERE ld.project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL)
			  AND ld.enabled = true
			ORDER BY ld.created_at DESC, ld.id DESC
			OFFSET $2
		)
	`, orgID, maxDrains)
	if err != nil {
		return 0, fmt.Errorf("deactivate excess log drains: %w", err)
	}
	return result.RowsAffected(), nil
}

// DeactivateExcessNotificationChannelsByProject disables notification channels
// beyond the per-project limit. Keeps the most recently created channels and
// disables the oldest excess ones.
func (q *Queries) DeactivateExcessNotificationChannelsByProject(ctx context.Context, projectID string, maxChannels int) (int64, error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeactivateExcessNotificationChannelsByProject")
	defer span.End()

	result, err := q.db.Exec(ctx, `
		UPDATE notification_channels SET enabled = false, updated_at = NOW()
		WHERE id IN (
			SELECT nc.id FROM notification_channels nc
			WHERE nc.project_id = $1
			  AND nc.enabled = true
			ORDER BY nc.created_at DESC, nc.id DESC
			OFFSET $2
		)
	`, projectID, maxChannels)
	if err != nil {
		return 0, fmt.Errorf("deactivate excess notification channels: %w", err)
	}
	return result.RowsAffected(), nil
}

// CountWebhookSubscriptionsByProject counts webhook subscriptions for a project.
func (q *Queries) CountWebhookSubscriptionsByProject(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountWebhookSubscriptionsByProject")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM webhook_subscriptions
		WHERE project_id = $1 AND active = true
	`, projectID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count webhook subscriptions by project: %w", err)
	}
	return count, nil
}
