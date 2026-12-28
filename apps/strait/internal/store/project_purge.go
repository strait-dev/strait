package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// The purge removes what a soft-deleted project left behind, children before
// parents and the project row last, in transactions of bounded size.
// specs/purge models it against a revive, a run insert and a crash.
//
// The Record is not part of these transactions, and the application role cannot
// remove it. PurgeRecordBatch does, on a strait_purge connection, once the
// project row is gone.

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
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One transaction that deletes in foreign key order.
func (q *Queries) PurgeProjectBatch(ctx context.Context, scope ProjectScope, deletedBefore time.Time, limit int) (PurgeBatch, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeProjectBatch")
	defer span.End()

	projectID, _, err := bindScope(scope)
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
		if err := tq.EnterPlatformScope(ctx); err != nil {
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

// purgeOrdered is purgeOwned for a table that nodes lease rows of. A claim keeps
// the lock of a row that changed under it until its statement ends, so a purge
// that deletes in physical order can hold a higher row while it waits for a
// lower one the claim holds, and the claim then waits for the purge. This reads
// the rows without a lock, locks them in key order, and deletes the ones it
// locked (specs/rowclaim). key names the primary key columns.
func purgeOrdered(table string, key ...string) purgeStep {
	return purgeExec(table, purgeOrderedQuery(table, key...))
}

func purgeOrderedQuery(table string, key ...string) string {
	column := func(prefix string) string {
		cols := make([]string, len(key))
		for i, k := range key {
			cols[i] = prefix + k
		}
		return strings.Join(cols, ", ")
	}
	join := func(left, right string) string {
		conds := make([]string, len(key))
		for i, k := range key {
			conds[i] = left + k + ` = ` + right + k
		}
		return strings.Join(conds, ` AND `)
	}
	return `
		WITH picked AS MATERIALIZED (
			SELECT ` + column("t.") + ` FROM ` + table + ` t WHERE t.project_id = $1 LIMIT $2
		), locked AS MATERIALIZED (
			SELECT ` + column("l.") + `
			FROM (SELECT ` + column("") + ` FROM picked ORDER BY ` + column("") + `) p
			CROSS JOIN LATERAL (
				SELECT ` + column("t.") + ` FROM ` + table + ` t
				WHERE ` + join("t.", "p.") + ` AND t.project_id = $1
				FOR UPDATE OF t
			) l
		)
		DELETE FROM ` + table + ` d
		USING locked
		WHERE ` + join("d.", "locked.")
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
//
//nolint:gocognit // Two nested loops: rounds of steps until a round deletes nothing.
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
// event is written: nothing of the project is left to hear it. It leaves the
// pipeline runs, whose steps the purge deletes in batches of their own first.
func purgeRuns(ctx context.Context, q *Queries, projectID string, limit int64) (deleted int64, done bool, err error) {
	ids, err := q.sweepRunIDs(ctx, `r.project_id = $1 AND r.kind <> 'pipeline'`, sweepRunTimeline, "id", projectID, int(limit))
	if err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	if len(ids) == 0 {
		return 0, false, nil
	}
	if err := q.deleteRunSideRows(ctx, ids); err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	// run_parked goes before run_slots, so freeing the slots releases nothing.
	for _, table := range []string{"strait_pgque_ready_events", "run_events", "run_attempts", "run_parked", "run_slots"} {
		if _, err := q.db.Exec(ctx, `DELETE FROM `+table+` WHERE run_id = ANY($1::uuid[])`, ids); err != nil {
			return 0, false, fmt.Errorf("purge %s: %w", table, err)
		}
	}
	// run-kinds: job, workflow, agent, external. sweepRunIDs chose the runs with the condition above.
	if _, err := q.db.Exec(ctx, `DELETE FROM runs WHERE id = ANY($1::uuid[])`, ids); err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	// The batch may have been cut short by the timeline budget rather than by
	// running out of runs.
	var more bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE project_id = $1 AND kind <> 'pipeline')`, projectID).Scan(&more); err != nil {
		return 0, false, fmt.Errorf("purge runs: %w", err)
	}
	return int64(len(ids)), more, nil
}

const (
	purgeOfSources     = `t.source_id IN (SELECT id FROM event_sources WHERE project_id = $1)`
	purgeOfPipelineRun = `t.pipeline_run_id IN (SELECT id FROM runs WHERE project_id = $1 AND kind = 'pipeline')`
	purgeOfJob         = `t.job_id IN (SELECT id FROM jobs WHERE project_id = $1)`
)

// purgeSteps runs in order: a table comes after every table that points at it.
// A table that carries a project id belongs here or among the tables the purge
// keeps; TestPurgeCoversEveryProjectTable holds the two lists to the schema.
var purgeSteps = []purgeStep{
	// Delivery configuration goes first, so nothing is sent for the deletes that
	// follow.
	purgeOrdered("webhook_deliveries", "id"),
	purgeOwned("webhook_subscriptions"),
	// After the deliveries that it signs, so that none is left to be sent unsigned.
	purgeOwned("project_webhook_secrets"),
	purgeOwned("webhook_url_approvals"),
	purgeOwned("webhook_url_reviews"),
	purgeOrdered("notification_deliveries", "id"),
	purgeOwned("notification_channels"),
	purgeOrdered("log_drain_cursors", keyProjectID, "drain_id"),
	purgeOwned("log_drains"),
	// With its drains gone the relay appends nothing more.
	purgeOwned("log_drain_feed"),
	purgeOwned("run_waits"),
	purgeOwned("workflow_run_waits"),
	purgeOwned("workflow_run_pauses"),
	purgeOwned("workflow_cleanups"),
	purgeRows("event_subscriptions", purgeOfSources),
	purgeOwned("events"),
	// After events, whose deletes write to it.
	purgeOwned("project_event_counts"),
	purgeOwned("event_sources"),

	purgeOwned("timers"),
	purgeOwned("pipeline_dead_letters"),
	purgeOwned("cost_holds"),
	purgeOwned("cost_reservations"),
	purgeOwned("run_cost_owed"),
	// The timer leader and a decision lock approvals in id order.
	purgeOwned("approval_decisions"),
	purgeOrdered("approvals", "id"),
	purgeOwned("approval_routes"),
	purgeOwned("approval_settings"),
	purgeRuns,
	purgeBigValues,
	// A workflow run names its version by id only, so the versions go once the runs are gone.
	purgeOwned("workflow_run_steps"),
	purgeOwned("workflow_versions"),
	purgeOwned("workflows"),
	purgeOwned("workflow_endpoints"),
	purgeOwned("worker_signing_secrets"),

	purgeRows("pipeline_step_decisions", purgeOfPipelineRun),
	purgeRows("compensation_runs", purgeOfPipelineRun),
	purgeRows("pipeline_run_labels", purgeOfPipelineRun),
	purgeRows("pipeline_step_runs", purgeOfPipelineRun),
	purgeOwned("pipeline_undo_waits"),
	// A pipeline run goes once its rows above are gone, so deleting it cascades to none of them.
	purgeRows("runs", `t.project_id = $1 AND t.kind = 'pipeline'`),
	purgeOwned("pipeline_simulations"),
	purgeOwned("canary_deployments"),
	purgeOwned("pipeline_policies"),
	purgeOwned("pipeline_versions"),
	purgeOwned("pipelines"),

	purgeRows("outbox_claims", `t.outbox_id IN (SELECT id FROM enqueue_outbox WHERE project_id = $1)`),
	purgeOwned("enqueue_outbox"),
	purgePartitioned("enqueue_outbox_history", "id, consumed_at"),
	purgeOwned("batch_operations"),
	purgeOwned("batch_buffer"),
	purgeOwned("debounce_pending"),
	purgeOwned("trigger_keys"),
	purgeRows("job_cost_estimates", purgeOfJob),
	purgeRows("job_slo_evaluations", `t.slo_id IN (SELECT id FROM job_slos WHERE project_id = $1)`),
	purgeOwned("job_slos"),
	purgeOwned("run_stats"),
	purgeOwned("endpoint_health_scores"),
	purgeOwned("job_memory"),
	purgeRows("job_dependencies", purgeOfJob),
	purgeOwned("job_versions"),
	// Budgets of an organization name no project and stay.
	purgeRows("cost_budget_breaches", `t.budget_id IN (SELECT id FROM cost_budgets WHERE project_id = $1)`),
	purgeOwned("cost_budgets"),
	purgeOwned("secrets"),
	purgeOwned("connections"),
	purgeOwned("schedules"),
	purgeOwned("jobs"),
	purgeOwned("job_groups"),
	purgeOwned("deployment_versions"),
	purgeUntilEmpty(purgeRows("environments", `t.project_id = $1
		AND NOT EXISTS (SELECT 1 FROM environments child WHERE child.project_id = t.project_id AND child.parent_environment_id = t.id)`)),

	purgeOwned("api_keys"),
	purgeOwned("support_grants"),
	purgeOwned("cli_device_codes"),
	purgeOwned("project_member_roles"),
	purgeOwned("oidc_claim_mappings"),
	purgeOwned("project_roles"),
	purgeOwned("resource_policies"),
	purgeOwned("tag_policies"),
	purgeOwned("billing_cost_events"),
	// Leases go first: taking one back writes the project's usage_daily.
	purgeOwned("usage_leases"),
	purgeOwned("usage_daily"),
	purgeOwned("project_rate_limits"),
	purgeOwned("idempotency_keys"),
	purgeOrdered("worker_tasks", "id"),
	purgeOwned("workers"),
	purgeOwned("project_settings"),

	// Last, so that the events captured for the deletes above go too.
	purgeOwned("event_export_dead"),
	purgeOwned("event_sink_owed"),
	purgePartitioned("event_outbox", "id"),
}
