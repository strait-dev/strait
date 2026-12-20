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

// Schedule fire claims live in idempotency_keys under (project_id, key). The
// functions here join the transaction bound to ctx, however the Queries value
// was built, so a claim commits only together with the work it stands for.

func bindCronFireScope(_ context.Context, projectID string) (string, error) {
	scope, err := NewProjectScope(projectID)
	if err != nil {
		return "", err
	}
	projectID, _, err = bindScope(scope)
	return projectID, err
}

func (q *Queries) cronFireQueries(ctx context.Context) *Queries {
	if tx, ok := TxFromContext(ctx); ok {
		return q.withDB(tx)
	}
	return q
}

// TryAcquireCronFire claims one fire key for ttl and reports whether this call
// took it. A live claim is left untouched and an expired one is taken over. A
// concurrent claim of the same key waits for the first transaction to end, so a
// rolled back fire leaves the key free.
func (q *Queries) TryAcquireCronFire(ctx context.Context, projectID, key string, ttl time.Duration) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TryAcquireCronFire")
	defer span.End()

	projectID, err := bindCronFireScope(ctx, projectID)
	if err != nil {
		return false, fmt.Errorf("claim cron fire: %w", err)
	}

	var claimed bool
	err = q.cronFireQueries(ctx).db.QueryRow(ctx, `
		INSERT INTO idempotency_keys (project_id, key, status, expires_at)
		VALUES ($1, $2, 'completed', NOW() + $3 * INTERVAL '1 second')
		ON CONFLICT (project_id, key) DO UPDATE
		SET status = EXCLUDED.status,
		    expires_at = EXCLUDED.expires_at,
		    created_at = NOW(),
		    response_status = NULL,
		    response_headers = NULL,
		    response_body = NULL
		WHERE idempotency_keys.expires_at <= NOW()
		RETURNING TRUE`,
		projectID, key, ttl.Seconds(),
	).Scan(&claimed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim cron fire: %w", err)
	}
	return claimed, nil
}

// KeepCronFire sets how long a claimed fire key lives. A fire that cannot
// commit with its claim takes a short claim first and keeps it once done.
func (q *Queries) KeepCronFire(ctx context.Context, projectID, key string, ttl time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.KeepCronFire")
	defer span.End()

	projectID, err := bindCronFireScope(ctx, projectID)
	if err != nil {
		return fmt.Errorf("keep cron fire: %w", err)
	}

	if _, err := q.cronFireQueries(ctx).db.Exec(ctx, `
		UPDATE idempotency_keys
		SET expires_at = NOW() + $3 * INTERVAL '1 second'
		WHERE project_id = $1 AND key = $2`,
		projectID, key, ttl.Seconds(),
	); err != nil {
		return fmt.Errorf("keep cron fire: %w", err)
	}
	return nil
}

// GetCronFireRunID returns the id of the pipeline or workflow run that carries the fire key, or "". A replayed fire
// finds its run by it. A pipeline run has the key in its tags, and the unique index on it refuses the second run of
// two fires that both find none. A workflow run has it as its idempotency key.
func (q *Queries) GetCronFireRunID(ctx context.Context, projectID string, kind ScheduleKind, targetID, key string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCronFireRunID")
	defer span.End()

	query := `SELECT id::text FROM runs
		WHERE kind = 'pipeline' AND definition_id = $1 AND project_id = $2 AND triggered_by = 'cron'
		  AND tags ->> 'cron_fire_key' = $3 LIMIT 1`
	if kind == ScheduleKindWorkflow {
		query = `SELECT id::text FROM runs
		WHERE kind = 'workflow' AND definition_id = $1 AND project_id = $2 AND triggered_by = 'cron'
		  AND idempotency_key = $3 LIMIT 1`
	}
	var id string
	err := q.cronFireQueries(ctx).db.QueryRow(ctx, query, targetID, projectID, key).Scan(&id)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("look up the run of a schedule fire: %w", err)
	}
	return id, nil
}

// CountUnfinishedWorkflowRuns counts the runs of a workflow that have not ended.
func (q *Queries) CountUnfinishedWorkflowRuns(ctx context.Context, scope ProjectScope, workflowID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountUnfinishedWorkflowRuns")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("count unfinished workflow runs: %w", err)
	}
	var count int
	if err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs
		WHERE kind = 'workflow' AND definition_id = $1 AND project_id = $2 AND index_state IN `+runUnfinishedIndexStates,
		workflowID, projectID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count unfinished workflow runs: %w", err)
	}
	return count, nil
}

// ListPipelineRunsReplacedByCronFire lists the open runs of a pipeline that are older than the run of the
// fire, which cancel_running cancels.
func (q *Queries) ListPipelineRunsReplacedByCronFire(ctx context.Context, scope ProjectScope, pipelineID, key string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsReplacedByCronFire")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list replaced pipeline runs: %w", err)
	}
	rows, err := q.cronFireQueries(ctx).db.Query(ctx, `
		SELECT o.id::text
		FROM runs f
		JOIN runs o ON o.kind = 'pipeline' AND o.definition_id = f.definition_id AND o.project_id = f.project_id
			AND o.index_state IN `+pipelineRunOpenIndexStates+` AND (o.created_at, o.id) < (f.created_at, f.id)
		WHERE f.kind = 'pipeline' AND f.definition_id = $1 AND f.project_id = $2 AND f.triggered_by = 'cron'
		  AND f.tags ->> 'cron_fire_key' = $3
		ORDER BY o.id`,
		pipelineID, projectID, key)
	if err != nil {
		return nil, fmt.Errorf("list replaced pipeline runs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list replaced pipeline runs: %w", err)
	}
	return ids, nil
}

// CancelRunsReplacedByCronFire cancels the active runs of the job but those in keepRunIDs, and every unfinished run
// below them, for the cancel_running overlap policy. Inside a fire transaction it uses a
// savepoint, so both cancels commit with the new run and a failed one still lets that run commit.
func (q *Queries) CancelRunsReplacedByCronFire(ctx context.Context, jobID string, keepRunIDs []string, reason string) ([]CanceledRun, error) {
	tx, ok := TxFromContext(ctx)
	if !ok {
		var canceled []CanceledRun
		err := q.withTx(ctx, func(txQ *Queries) error {
			var err error
			canceled, err = txQ.cancelReplacedRuns(ctx, jobID, keepRunIDs, reason)
			return err
		})
		if err != nil {
			return nil, err
		}
		return canceled, nil
	}

	savepoint, err := tx.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin cron cancel savepoint: %w", err)
	}
	canceled, err := q.withDB(savepoint).cancelReplacedRuns(ContextWithTx(ctx, savepoint), jobID, keepRunIDs, reason)
	if err != nil {
		if rollbackErr := savepoint.Rollback(ctx); rollbackErr != nil {
			return nil, errors.Join(err, fmt.Errorf("roll back cron cancel savepoint: %w", rollbackErr))
		}
		return nil, err
	}
	if err := savepoint.Commit(ctx); err != nil {
		return nil, fmt.Errorf("release cron cancel savepoint: %w", err)
	}
	return canceled, nil
}

func (q *Queries) cancelReplacedRuns(ctx context.Context, jobID string, keepRunIDs []string, reason string) ([]CanceledRun, error) {
	canceled, err := q.cancelActiveRunsForJob(ctx, jobID, keepRunIDs, reason)
	if err != nil || len(canceled) == 0 {
		return canceled, err
	}
	parentIDs := lo.Map(canceled, func(run CanceledRun, _ int) string { return run.ID })
	if _, err := q.cancelDescendantsOf(ctx, parentIDs, time.Now().UTC(), "parent canceled by cron overlap policy", ""); err != nil {
		return nil, err
	}
	return canceled, nil
}

// getWorkflowRunOfFire returns the workflow run that carries the fire key, or nil.
func (q *Queries) getWorkflowRunOfFire(ctx context.Context, projectID, workflowID, key string) (*domain.WorkflowRun, error) {
	id, err := q.GetCronFireRunID(ctx, projectID, ScheduleKindWorkflow, workflowID, key)
	if err != nil || id == "" {
		return nil, err
	}
	return q.getWorkflowRun(ctx, projectID, "", id)
}

// CancelWorkflowRunsReplacedByCronFire cancels the unfinished runs of a workflow that are older than the run of the
// fire, for the cancel_running overlap policy, and every run below them. It returns how many it canceled. It can run
// again after a crash, and a scheduler that fell behind cancels no newer run.
func (q *Queries) CancelWorkflowRunsReplacedByCronFire(ctx context.Context, scope ProjectScope, workflowID, runID, reason string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelWorkflowRunsReplacedByCronFire")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("cancel replaced workflow runs: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT o.id::text FROM runs f
		JOIN runs o ON o.kind = 'workflow' AND o.definition_id = f.definition_id AND o.project_id = f.project_id
			AND o.index_state IN `+runUnfinishedIndexStates+` AND (o.created_at, o.id) < (f.created_at, f.id)
		WHERE f.id = $1 AND f.kind = 'workflow' AND f.definition_id = $2 AND f.project_id = $3
		ORDER BY o.id`, runID, workflowID, projectID)
	if err != nil {
		return 0, fmt.Errorf("cancel replaced workflow runs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmt.Errorf("cancel replaced workflow runs: %w", err)
	}
	canceled := 0
	for _, id := range ids {
		out, err := q.CancelWorkflowRun(ctx, scope, id, reason, time.Now().UTC())
		if errors.Is(err, ErrWorkflowRunFinal) || errors.Is(err, ErrRunNotFound) {
			// It ended on its own since it was listed.
			continue
		}
		if err != nil {
			return canceled, err
		}
		if out.Changed {
			canceled++
		}
	}
	return canceled, nil
}

// CronFireClaim is one fire key to claim.
type CronFireClaim struct {
	ProjectID string
	Key       string
	TTL       time.Duration
}

// ClaimCronFires is TryAcquireCronFire for many keys in one statement. It
// returns the keys this call took. Each key may appear once.
func (q *Queries) ClaimCronFires(ctx context.Context, claims []CronFireClaim) (map[string]bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimCronFires")
	defer span.End()

	projectIDs := make([]string, len(claims))
	keys := make([]string, len(claims))
	ttls := make([]float64, len(claims))
	for i, claim := range claims {
		projectID, err := bindCronFireScope(ctx, claim.ProjectID)
		if err != nil {
			return nil, fmt.Errorf("claim cron fires: %w", err)
		}
		projectIDs[i], keys[i], ttls[i] = projectID, claim.Key, claim.TTL.Seconds()
	}

	rows, err := q.cronFireQueries(ctx).db.Query(ctx, `
		INSERT INTO idempotency_keys (project_id, key, status, expires_at)
		SELECT c.project_id, c.key, 'completed', NOW() + c.ttl * INTERVAL '1 second'
		FROM unnest($1::uuid[], $2::text[], $3::float8[]) AS c(project_id, key, ttl)
		ORDER BY c.project_id, c.key
		ON CONFLICT (project_id, key) DO UPDATE
		SET status = EXCLUDED.status,
		    expires_at = EXCLUDED.expires_at,
		    created_at = NOW(),
		    response_status = NULL,
		    response_headers = NULL,
		    response_body = NULL
		WHERE idempotency_keys.expires_at <= NOW()
		RETURNING key`,
		projectIDs, keys, ttls,
	)
	if err != nil {
		return nil, fmt.Errorf("claim cron fires: %w", err)
	}
	taken, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("claim cron fires: %w", err)
	}
	return lo.SliceToMap(taken, func(key string) (string, bool) { return key, true }), nil
}

// CronFireKept reports whether a claim has more than lease left, which means a
// fire was decided and its claim kept, not that one is under way.
func (q *Queries) CronFireKept(ctx context.Context, projectID, key string, lease time.Duration) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CronFireKept")
	defer span.End()

	projectID, err := bindCronFireScope(ctx, projectID)
	if err != nil {
		return false, fmt.Errorf("look up cron fire claim: %w", err)
	}
	var kept bool
	if err := q.cronFireQueries(ctx).db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM idempotency_keys
			WHERE project_id = $1 AND key = $2 AND expires_at > NOW() + $3 * INTERVAL '1 second'
		)`,
		projectID, key, lease.Seconds(),
	).Scan(&kept); err != nil {
		return false, fmt.Errorf("look up cron fire claim: %w", err)
	}
	return kept, nil
}

// ScheduleProjectLimits reads, for many projects at once, the settings a
// schedule fire is checked against: the run quotas, the time zone and the
// blocking daily cost budget. The other fields are zero. A project that changed
// no setting is absent, as GetProjectQuota returns nil for it.
func (q *Queries) ScheduleProjectLimits(ctx context.Context, system SystemScope, projectIDs []string) (map[string]*ProjectQuota, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ScheduleProjectLimits")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("read schedule project limits: %w", err)
	}

	rows, err := q.cronFireQueries(ctx).db.Query(ctx, `
		SELECT s.project_id, COALESCE(s.max_queued_runs, 0), COALESCE(s.max_running_runs, 0),
		       COALESCE(s.timezone, ''),
		       COALESCE((SELECT b.limit_microusd FROM cost_budgets b
		        WHERE b.project_id = s.project_id AND b.scope_kind = 'project' AND b.period = 'day'
		          AND b.on_breach = 'block'), 0)
		FROM project_settings s
		WHERE s.project_id = ANY($1::uuid[])`,
		projectIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("read schedule project limits: %w", err)
	}
	quotas, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*ProjectQuota, error) {
		quota := &ProjectQuota{}
		err := row.Scan(&quota.ProjectID, &quota.MaxQueuedRuns, &quota.MaxExecutingRuns,
			&quota.Timezone, &quota.MaxDailyCostMicrousd)
		return quota, err
	})
	if err != nil {
		return nil, fmt.Errorf("read schedule project limits: %w", err)
	}
	return lo.SliceToMap(quotas, func(quota *ProjectQuota) (string, *ProjectQuota) { return quota.ProjectID, quota }), nil
}

// ProjectRunCounts are the counts the project run quotas are compared with.
type ProjectRunCounts struct {
	Queued    int
	Executing int
}

// CountRunsByProjects is CountProjectQueuedRuns and CountProjectActiveRuns for
// many projects in one statement.
func (q *Queries) CountRunsByProjects(ctx context.Context, system SystemScope, projectIDs []string) (map[string]ProjectRunCounts, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunsByProjects")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("count runs by projects: %w", err)
	}

	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	rows, err := q.cronFireQueries(ctx).db.Query(ctx, `
		SELECT unfinished.project_id, unfinished.runs - COALESCE(running.runs, 0), COALESCE(running.runs, 0)
		FROM (
			SELECT project_id, count(*) AS runs FROM runs
			WHERE project_id = ANY($1::uuid[]) AND index_state IN ('active', 'scheduled')
			GROUP BY project_id
		) unfinished
		LEFT JOIN (
			SELECT r.project_id, count(*) AS runs FROM `+runningRunsOf("= ANY($1::uuid[])")+`
			GROUP BY r.project_id
		) running USING (project_id)`,
		projectIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("count runs by projects: %w", err)
	}
	counts := make(map[string]ProjectRunCounts, len(projectIDs))
	var projectID string
	var count ProjectRunCounts
	if _, err := pgx.ForEachRow(rows, []any{&projectID, &count.Queued, &count.Executing}, func() error {
		counts[projectID] = count
		return nil
	}); err != nil {
		return nil, fmt.Errorf("count runs by projects: %w", err)
	}
	return counts, nil
}

// JobWindow asks for the runs a job got in the last Window.
type JobWindow struct {
	JobID  string
	Window time.Duration
}

// CountRunsForJobsSince is CountRunsForJobSince for many jobs in one statement.
func (q *Queries) CountRunsForJobsSince(ctx context.Context, system SystemScope, windows []JobWindow) (map[string]int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunsForJobsSince")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("count runs for jobs: %w", err)
	}

	ids := lo.Map(windows, func(w JobWindow, _ int) string { return w.JobID })
	seconds := lo.Map(windows, func(w JobWindow, _ int) float64 { return w.Window.Seconds() })
	// run-kinds: job. The statement names the job.
	return q.countByJob(ctx, `
		SELECT w.id, count(r.definition_id)
		FROM unnest($1::uuid[], $2::float8[]) AS w(id, seconds)
		LEFT JOIN runs r ON r.definition_id = w.id AND r.created_at >= NOW() - w.seconds * INTERVAL '1 second'
		GROUP BY w.id`, ids, seconds)
}

// CountActiveRunsForJobs is CountActiveRunsForJob for many jobs in one
// statement, leaving out the runs in excludeRunIDs.
func (q *Queries) CountActiveRunsForJobs(ctx context.Context, system SystemScope, jobIDs, excludeRunIDs []string) (map[string]int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountActiveRunsForJobs")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("count active runs for jobs: %w", err)
	}

	if excludeRunIDs == nil {
		excludeRunIDs = []string{}
	}
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	return q.countByJob(ctx, `
		SELECT definition_id, count(*)
		FROM runs
		WHERE definition_id = ANY($1::uuid[]) AND index_state IN `+runUnfinishedIndexStates+` AND NOT (id = ANY($2::uuid[]))
		GROUP BY definition_id`, jobIDs, excludeRunIDs)
}

func (q *Queries) countByJob(ctx context.Context, query string, args ...any) (map[string]int, error) {
	rows, err := q.cronFireQueries(ctx).db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("count runs by job: %w", err)
	}
	counts := map[string]int{}
	var jobID string
	var count int
	if _, err := pgx.ForEachRow(rows, []any{&jobID, &count}, func() error {
		counts[jobID] = count
		return nil
	}); err != nil {
		return nil, fmt.Errorf("count runs by job: %w", err)
	}
	return counts, nil
}
