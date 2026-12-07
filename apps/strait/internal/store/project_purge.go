package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// The purge removes what a soft-deleted project left behind, children before
// parents and the project row last, in transactions of bounded size.
// specs/purge models it against a revive, a run insert and a crash.
//
// The Record is not purged. The application role trims a chain only through
// record_trim, so a purged project's chain, its checkpoints, signing keys, legal
// holds and undelivered entries stay, and record retention ages the chain out. A
// project with a chain also keeps its settings row, which holds how long.

// PurgeBatch is the result of one purge transaction.
type PurgeBatch struct {
	// Deleted counts the rows the batch removed, a run and its child rows
	// counting once.
	Deleted int64
	// Done reports that there is nothing left to purge, or that the project is
	// no longer due.
	Done bool
}

// ListPurgeableProjects returns the projects soft-deleted at or before the given
// time, oldest first.
func (q *Queries) ListPurgeableProjects(ctx context.Context, system SystemScope, deletedBefore time.Time) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPurgeableProjects")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list purgeable projects: %w", err)
	}
	rows, err := q.db.Query(ctx, `SELECT id::text FROM projects WHERE deleted_at <= $1 ORDER BY deleted_at, id`, deletedBefore)
	if err != nil {
		return nil, fmt.Errorf("list purgeable projects: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list purgeable projects: %w", err)
	}
	return ids, nil
}

// PurgeProjectBatch deletes up to about limit rows of one project soft-deleted at
// or before deletedBefore, in one transaction. The first batch marks the project
// so that it can no longer be revived.
func (q *Queries) PurgeProjectBatch(ctx context.Context, scope ProjectScope, deletedBefore time.Time, limit int) (PurgeBatch, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeProjectBatch")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return PurgeBatch{}, fmt.Errorf("purge project: %w", err)
	}
	if limit <= 0 {
		return PurgeBatch{}, fmt.Errorf("purge project: batch limit %d is not positive", limit)
	}

	var batch PurgeBatch
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		batch = PurgeBatch{}
		// The lock holds off a revive and a run insert until this batch ends,
		// and the condition is checked here because either may have won since the
		// project was listed.
		var marked bool
		err := tq.db.QueryRow(ctx,
			`SELECT purge_started_at IS NOT NULL FROM projects WHERE id = $1 AND deleted_at <= $2 FOR UPDATE`,
			projectID, deletedBefore).Scan(&marked)
		if errors.Is(err, pgx.ErrNoRows) {
			batch.Done = true
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock project: %w", err)
		}
		if !marked {
			if _, err := tq.db.Exec(ctx, `UPDATE projects SET purge_started_at = now() WHERE id = $1`, projectID); err != nil {
				return fmt.Errorf("mark project: %w", err)
			}
		}
		// Change capture finds a row's project through its parent and files the
		// event under it, which a session bound to one project cannot always do.
		// Every statement below names the project itself.
		if err := tq.ClearProjectContext(ctx); err != nil {
			return err
		}

		for _, step := range purgeSteps {
			deleted, more, err := step(ctx, tq, projectID, int64(limit)-batch.Deleted)
			if err != nil {
				return err
			}
			batch.Deleted += deleted
			if more || batch.Deleted >= int64(limit) {
				return nil
			}
		}
		if _, err := tq.db.Exec(ctx, `DELETE FROM projects WHERE id = $1`, projectID); err != nil {
			return fmt.Errorf("delete project: %w", err)
		}
		batch.Deleted++
		batch.Done = true
		return nil
	})
	if err != nil {
		return PurgeBatch{}, fmt.Errorf("purge project: %w", err)
	}
	return batch, nil
}

// purgeStep deletes up to limit rows of the project. more reports that it may
// have rows left, which ends the batch.
type purgeStep func(ctx context.Context, q *Queries, projectID string, limit int64) (deleted int64, more bool, err error)

// purgeRows deletes the rows of table, read as t, that match where. $1 is the
// project id.
func purgeRows(table, where string) purgeStep {
	query := `DELETE FROM ` + table + ` WHERE ctid = ANY(ARRAY(SELECT t.ctid FROM ` + table + ` t WHERE ` + where + ` LIMIT $2))`
	return purgeExec(table, query)
}

// purgeOwned deletes the rows of a table that carries the project id.
func purgeOwned(table string) purgeStep {
	return purgeRows(table, `t.project_id = $1`)
}

// purgePartitioned is purgeOwned for a partitioned table, where a row's place
// does not identify it. key is the table's primary key.
func purgePartitioned(table, key string) purgeStep {
	query := `DELETE FROM ` + table + ` WHERE (` + key + `) IN (SELECT ` + key + ` FROM ` + table + ` WHERE project_id = $1 LIMIT $2)`
	return purgeExec(table, query)
}

func purgeExec(table, query string) purgeStep {
	return func(ctx context.Context, q *Queries, projectID string, limit int64) (int64, bool, error) {
		tag, err := q.db.Exec(ctx, query, projectID, limit)
		if err != nil {
			return 0, false, fmt.Errorf("purge %s: %w", table, err)
		}
		return tag.RowsAffected(), tag.RowsAffected() >= limit, nil
	}
}

// purgeUntilEmpty repeats steps whose rows free one another, such as a tree
// deleted leaf first, until a whole round deletes nothing.
func purgeUntilEmpty(steps ...purgeStep) purgeStep {
	return func(ctx context.Context, q *Queries, projectID string, limit int64) (int64, bool, error) {
		var total int64
		for {
			var round int64
			for _, step := range steps {
				deleted, _, err := step(ctx, q, projectID, limit-total)
				if err != nil {
					return total, false, err
				}
				total += deleted
				round += deleted
				if total >= limit {
					return total, true, nil
				}
			}
			if round == 0 {
				return total, false, nil
			}
		}
	}
}

// purgeRuns deletes runs in every state with their child rows. No run.deleted
// event is written: nothing of the project is left to hear it.
func purgeRuns(ctx context.Context, q *Queries, projectID string, limit int64) (int64, bool, error) {
	ids, err := q.sweepRunIDs(ctx, `r.project_id = $1`, "id", projectID, int(limit))
	if err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	if len(ids) == 0 {
		return 0, false, nil
	}
	if err := q.deleteRunSideRows(ctx, ids); err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	for _, table := range []string{"strait_pgque_ready_events", "run_events", "run_attempts", "run_slots"} {
		if _, err := q.db.Exec(ctx, `DELETE FROM `+table+` WHERE run_id = ANY($1::uuid[])`, ids); err != nil {
			return 0, false, fmt.Errorf("purge %s: %w", table, err)
		}
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM runs WHERE id = ANY($1::uuid[])`, ids); err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	// The batch may have been cut short by the timeline budget rather than by
	// running out of runs.
	var more bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE project_id = $1)`, projectID).Scan(&more); err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	return int64(len(ids)), more, nil
}

// purgeSettings removes the settings row, or strips it to what record retention
// reads when the project has a chain.
func purgeSettings(ctx context.Context, q *Queries, projectID string, _ int64) (int64, bool, error) {
	var chained bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM record_heads WHERE project_id = $1)`, projectID).Scan(&chained); err != nil {
		return 0, false, fmt.Errorf("purge project settings: %w", err)
	}
	if chained {
		// The condition keeps a repeated batch from capturing a change each time.
		if _, err := q.db.Exec(ctx, `
			UPDATE project_settings SET preferences = '{}'::jsonb, timezone = NULL, default_region = NULL
			WHERE project_id = $1 AND (preferences <> '{}'::jsonb OR timezone IS NOT NULL OR default_region IS NOT NULL)`,
			projectID); err != nil {
			return 0, false, fmt.Errorf("purge project settings: %w", err)
		}
		return 0, false, nil
	}
	tag, err := q.db.Exec(ctx, `DELETE FROM project_settings WHERE project_id = $1`, projectID)
	if err != nil {
		return 0, false, fmt.Errorf("purge project settings: %w", err)
	}
	return tag.RowsAffected(), false, nil
}

const (
	purgeOfSources     = `t.source_id IN (SELECT id FROM event_sources WHERE project_id = $1)`
	purgeOfWorkflowRun = `t.workflow_run_id IN (SELECT id FROM workflow_runs WHERE project_id = $1)`
	purgeOfJob         = `t.job_id IN (SELECT id FROM jobs WHERE project_id = $1)`
)

// purgeSteps runs in order: a table comes after every table that points at it.
// A table that carries a project id belongs here or among the Record tables the
// purge keeps; TestPurgeCoversEveryProjectTable holds the two lists to the
// schema.
var purgeSteps = []purgeStep{
	// Delivery configuration goes first, so nothing is sent for the deletes that
	// follow.
	purgeOwned("webhook_deliveries"),
	purgeOwned("webhook_subscriptions"),
	purgeOwned("notification_deliveries"),
	purgeOwned("notification_channels"),
	purgeOwned("log_drains"),
	purgeOwned("event_triggers"),
	purgeRows("event_subscriptions", purgeOfSources),
	purgeOwned("event_sources"),

	purgeRuns,

	purgeRows("workflow_progression_events", purgeOfWorkflowRun),
	purgeRows("workflow_step_decisions", purgeOfWorkflowRun),
	purgeRows("workflow_step_approvals", purgeOfWorkflowRun),
	purgeRows("compensation_runs", purgeOfWorkflowRun),
	purgeRows("workflow_run_labels", purgeOfWorkflowRun),
	// A child pipeline run points at its parent's step run.
	purgeUntilEmpty(
		purgeRows("workflow_step_runs", purgeOfWorkflowRun+
			` AND NOT EXISTS (SELECT 1 FROM workflow_runs child WHERE child.parent_step_run_id = t.id)`),
		purgeRows("workflow_runs", `t.project_id = $1
			AND NOT EXISTS (SELECT 1 FROM workflow_step_runs s WHERE s.workflow_run_id = t.id)`),
	),
	purgeOwned("workflow_simulations"),
	purgeOwned("canary_deployments"),
	purgeOwned("workflow_policies"),
	purgeRows("workflow_version_steps", `t.workflow_version_id IN (SELECT id FROM workflow_versions WHERE project_id = $1)`),
	purgeOwned("workflow_versions"),
	purgeOwned("workflow_snapshots"),
	purgeRows("workflow_steps", `t.workflow_id IN (SELECT id FROM workflows WHERE project_id = $1)`),
	purgeOwned("workflows"),

	purgeRows("outbox_claims", `t.outbox_id IN (SELECT id FROM enqueue_outbox WHERE project_id = $1)`),
	purgeOwned("enqueue_outbox"),
	purgePartitioned("enqueue_outbox_history", "id, consumed_at"),
	purgeOwned("batch_operations"),
	purgeOwned("batch_buffer"),
	purgeOwned("debounce_pending"),
	purgeRows("job_run_idempotency", purgeOfJob),
	purgeRows("job_cost_estimates", purgeOfJob),
	purgeRows("job_slo_evaluations", `t.slo_id IN (SELECT id FROM job_slos WHERE project_id = $1)`),
	purgeOwned("job_slos"),
	purgeOwned("job_stats_hourly"),
	purgeOwned("job_memory"),
	purgeRows("job_dependencies", purgeOfJob),
	purgeOwned("job_versions"),
	purgeOwned("secrets"),
	purgeOwned("connections"),
	purgeOwned("jobs"),
	purgeOwned("job_groups"),
	purgeOwned("deployment_versions"),
	purgeUntilEmpty(purgeRows("environments", `t.project_id = $1
		AND NOT EXISTS (SELECT 1 FROM environments child WHERE child.project_id = t.project_id AND child.parent_environment_id = t.id)`)),

	purgeOwned("api_keys"),
	purgeOwned("cli_device_codes"),
	purgeOwned("project_member_roles"),
	purgeOwned("project_roles"),
	purgeOwned("resource_policies"),
	purgeOwned("tag_policies"),
	purgeOwned("billing_cost_events"),
	purgeOwned("cost_stats_hourly"),
	purgeOwned("usage_daily"),
	purgeOwned("project_rate_limits"),
	purgeOwned("idempotency_keys"),
	purgeOwned("worker_tasks"),
	purgeOwned("workers"),
	purgeSettings,

	// Last, so that the events captured for the deletes above go too.
	purgeOwned("event_export_dead"),
	purgePartitioned("event_outbox", "id"),
}
