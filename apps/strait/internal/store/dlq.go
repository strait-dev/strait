package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The dead letter queue is the dead_letter runs no replay has been made of. A
// replay is a new run that names its original in replay_of_run_id; the original
// is never written again.
//
// run-kinds: all. It is right for a run of any kind.
const dlqNotReplayed = "NOT EXISTS (SELECT 1 FROM runs replay WHERE replay.replay_of_run_id = r.id)"

// DeadLetterQueuedSQL selects, from runs r, the dead letters still in the queue:
// not hidden and not replayed. Every depth that is counted uses it.
//
// run-kinds: job, workflow, agent, external. It finds runs by index_state.
const DeadLetterQueuedSQL = "r.state = 'dead_letter' AND r.index_state = 'dead_letter' AND r.visible_until IS NULL AND " + dlqNotReplayed

// ErrRunAlreadyReplayed refuses to replay a dead letter that has left the queue.
var ErrRunAlreadyReplayed = fmt.Errorf("%w: run was already replayed", ErrRunConflict)

// ListDeadLetterRunsScoped lists the project's dead letter queue with its hidden runs, newest first.
// A soft-deleted project lists none.
func (q *Queries) ListDeadLetterRunsScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeadLetterRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list dead letter runs: %w", err)
	}
	if limit <= 0 {
		limit = 50
	}
	args := sqlArgs{projectID}
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `SELECT ` + runSummaryColumns() + `
		FROM runs r
		WHERE r.project_id = $1
		  AND ` + liveProject("$1") + `
		  AND r.state = 'dead_letter' AND r.index_state = 'dead_letter'
		  AND ` + dlqNotReplayed +
		inEnvironment(&args, "r.environment_id", environmentID) +
		keysetAfter(&args, cursor, "r.created_at", "r.id", newestFirst) +
		keysetOrder("r.created_at", "r.id", newestFirst) + " LIMIT " + args.add(limit)
	return q.queryRuns(ctx, "list dead letter runs", query, args...)
}

// ListDeadLetterRunsFilteredScoped is ListDeadLetters for a job and for whether a run is hidden.
func (q *Queries) ListDeadLetterRunsFilteredScoped(ctx context.Context, scope TenantScope, jobID *string, masked *bool, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	filter := DeadLetterFilter{Masked: masked, Limit: limit, Cursor: cursor}
	if jobID != nil {
		filter.TargetID = *jobID
	}
	return q.ListDeadLetters(ctx, scope, filter)
}

// DeadLetterFilter narrows the dead letter queue. Empty fields do not.
type DeadLetterFilter struct {
	// TargetID is a job or a workflow.
	TargetID string
	Kinds    []domain.RunKind
	// FailureReasons say why the last attempt failed. The status of every dead letter is dead_letter.
	FailureReasons []domain.FailureReason
	// Masked keeps the hidden runs (true) or the others (false).
	Masked *bool
	// From and To hold the time the run was created, which orders the list: at or after From, and before To.
	From, To time.Time
	Limit    int
	Cursor   *domain.PageCursor
}

func (f DeadLetterFilter) narrow(args *sqlArgs) string {
	var clause string
	if f.TargetID != "" {
		clause += " AND r.definition_id = " + args.add(f.TargetID) + "::uuid"
	}
	if len(f.Kinds) > 0 {
		clause += " AND r.kind = ANY(" + args.add(f.Kinds) + ")"
	}
	if len(f.FailureReasons) > 0 {
		clause += " AND r.failure_reason = ANY(" + args.add(f.FailureReasons) + ")"
	}
	if f.Masked != nil {
		clause += " AND (r.visible_until IS NOT NULL) = " + args.add(*f.Masked)
	}
	if !f.From.IsZero() {
		clause += " AND r.created_at >= " + args.add(f.From)
	}
	if !f.To.IsZero() {
		clause += " AND r.created_at < " + args.add(f.To)
	}
	return clause
}

// ListDeadLetters lists the dead letter queue of the scope with its hidden runs, newest first. The filter is part of
// the statement, so a page is full whenever there are more rows.
func (q *Queries) ListDeadLetters(ctx context.Context, scope TenantScope, filter DeadLetterFilter) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeadLetters")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	if filter.Limit <= 0 {
		filter.Limit = 50
	}
	args := sqlArgs{projectID}
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `SELECT ` + runSummaryColumns() + `
		FROM runs r
		WHERE r.project_id = $1
		  AND ` + liveProject("$1") + `
		  AND r.state = 'dead_letter' AND r.index_state = 'dead_letter'
		  AND ` + dlqNotReplayed +
		filter.narrow(&args) +
		inEnvironment(&args, "r.environment_id", environmentID) +
		keysetAfter(&args, filter.Cursor, "r.created_at", "r.id", newestFirst) +
		keysetOrder("r.created_at", "r.id", newestFirst) + " LIMIT " + args.add(filter.Limit)
	return q.queryRuns(ctx, "list dead letters", query, args...)
}

// ListDeadLetterRunIDs returns up to limit visible runs of the scope's dead
// letter queue, oldest first.
func (q *Queries) ListDeadLetterRunIDs(ctx context.Context, scope TenantScope, limit int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeadLetterRunIDs")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}
	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list dead letter run ids: %w", err)
	}
	args := sqlArgs{projectID}
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `
		SELECT r.id FROM runs r
		WHERE r.project_id = $1 AND ` + DeadLetterQueuedSQL +
		inEnvironment(&args, "r.environment_id", environmentID) + `
		ORDER BY r.created_at
		LIMIT ` + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dead letter run ids: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list dead letter run ids: %w", err)
	}
	return ids, nil
}

// ReplayDeadLetter runs the transaction that replays a dead letter: it holds the
// original, refuses one already replayed, lets enqueue create the new run, and
// writes audit when one is given. Nothing is kept unless all of it succeeds.
func (q *Queries) ReplayDeadLetter(ctx context.Context, scope TenantScope, runID string, audit *domain.AuditEvent, enqueue func(context.Context, DBTX) error) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayDeadLetter")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("replay dead letter run: %w", err)
	}

	return q.WithTx(ctx, func(txCtx context.Context, tx DBTX) error {
		txQ := q.withDB(tx)
		if err := txQ.requireRunsInScope(txCtx, scope, runID); err != nil {
			return fmt.Errorf("replay dead letter run: %w", err)
		}
		if err := txQ.lockDeadLetter(txCtx, runID); err != nil {
			return fmt.Errorf("replay dead letter run: %w", err)
		}
		if err := enqueue(txCtx, tx); err != nil {
			return fmt.Errorf("replay dead letter run: %w", err)
		}
		if audit == nil {
			return nil
		}
		if err := txQ.AppendAuditEvents(txCtx, audit); err != nil {
			return fmt.Errorf("replay dead letter run: %w", err)
		}
		return nil
	})
}

// LockDeadLetterRuns locks, in the order of their ids, the rows of those of the
// runs that are dead letters of the scope's project, until the transaction of ctx
// ends. A transaction that replays several dead letters calls it first: each
// replay takes locks of the whole project besides its run's, and a run locked
// after those can close a cycle with another replay (specs/bulk-item-locks). As
// in lockDeadLetter the project is locked before the runs.
func (q *Queries) LockDeadLetterRuns(ctx context.Context, scope ProjectScope, runIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockDeadLetterRuns")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock dead letter runs: %w", err)
	}
	if _, err := q.db.Exec(ctx, `WITH `+runProjectLock("$1")+`
		SELECT r.id FROM runs r
		WHERE r.id = ANY($2::uuid[]) AND r.project_id = $1 AND r.kind <> 'pipeline' AND r.state = 'dead_letter' AND `+runProjectLive+`
		ORDER BY r.id
		FOR UPDATE OF r`, projectID, runIDs); err != nil {
		return fmt.Errorf("lock dead letter runs: %w", err)
	}
	return nil
}

// HasRateLimitedJob reports whether the job of any of the runs has a rate limit.
func (q *Queries) HasRateLimitedJob(ctx context.Context, scope ProjectScope, runIDs []string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HasRateLimitedJob")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("find rate limited jobs of runs: %w", err)
	}
	var limited bool
	// run-kinds: job. The join names the job.
	if err := q.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.definition_id AND j.project_id = r.project_id
			WHERE r.id = ANY($2::uuid[]) AND r.project_id = $1 AND j.rate_limit_max > 0 AND j.rate_limit_window_secs > 0)`,
		projectID, runIDs).Scan(&limited); err != nil {
		return false, fmt.Errorf("find rate limited jobs of runs: %w", err)
	}
	return limited, nil
}

// lockDeadLetter locks the project and then the run for the rest of the
// transaction. The check for an earlier replay is a second statement, so that it
// reads what a replay that held the lock before this one committed.
func (q *Queries) lockDeadLetter(ctx context.Context, runID string) error {
	var id string
	// run-kinds: job, workflow, agent, external. The caller read the run in its scope, which holds no pipeline run.
	err := q.db.QueryRow(ctx, `WITH `+runProjectLock("(SELECT project_id FROM runs WHERE id = $1::uuid)")+`
		SELECT r.id FROM runs r
		WHERE r.id = $1::uuid AND r.state = 'dead_letter' AND `+runProjectLive+`
		FOR UPDATE OF r`, runID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		state, _, _, stateErr := q.currentRunMutableState(ctx, runID)
		switch {
		case errors.Is(stateErr, pgx.ErrNoRows):
			return ErrRunNotFound
		case stateErr != nil:
			return fmt.Errorf("load run state: %w", stateErr)
		case state == domain.RunStateDeadLetter:
			// The state matched, so the lock was refused for the project.
			return fmt.Errorf("%w: run %s", ErrProjectNotFound, runID)
		}
		return fmt.Errorf("%w: run %s has status %s, expected dead_letter", ErrRunConflict, runID, state)
	}
	if err != nil {
		return fmt.Errorf("lock dead letter run: %w", err)
	}

	var replayed bool
	// run-kinds: job, workflow, agent, external. A replay has the kind of its source.
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE replay_of_run_id = $1::uuid)`, runID).Scan(&replayed); err != nil {
		return fmt.Errorf("look up replay of run: %w", err)
	}
	if replayed {
		return ErrRunAlreadyReplayed
	}
	return nil
}

// DLQJobDepth represents the dead-letter queue depth for a single job.
type DLQJobDepth struct {
	JobID             string
	WebhookURL        string
	DLQCount          int
	DLQAlertThreshold int
}

// ListDLQDepthByJob lists the jobs whose dead letter queue reached their alert threshold.
func (q *Queries) ListDLQDepthByJob(ctx context.Context) ([]DLQJobDepth, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDLQDepthByJob")
	defer span.End()

	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `
		SELECT r.definition_id, COALESCE(j.webhook_url, ''), count(*) AS dlq_count, j.dlq_alert_threshold
		FROM runs r
		JOIN jobs j ON j.id = r.definition_id
		WHERE ` + DeadLetterQueuedSQL + `
		  AND j.dlq_alert_threshold IS NOT NULL
		GROUP BY r.definition_id, j.webhook_url, j.dlq_alert_threshold
		HAVING count(*) >= j.dlq_alert_threshold`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list dlq depth by job: %w", err)
	}
	defer rows.Close()

	var results []DLQJobDepth
	for rows.Next() {
		var d DLQJobDepth
		if err := rows.Scan(&d.JobID, &d.WebhookURL, &d.DLQCount, &d.DLQAlertThreshold); err != nil {
			return nil, fmt.Errorf("scan dlq depth: %w", err)
		}
		results = append(results, d)
	}
	return results, rows.Err()
}

// deadLetterConflict explains why a dead_letter-only write matched no row.
func (q *Queries) deadLetterConflict(ctx context.Context, op, runID string) error {
	status, _, _, err := q.currentRunMutableState(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRunNotFound
		}
		return fmt.Errorf("%s: disambiguate: %w", op, err)
	}
	return fmt.Errorf("%w: run %s has status %s, expected dead_letter", ErrRunConflict, runID, status)
}

// UnmaskDLQRun clears visible_until on a dead-letter run so it is no
// longer hidden by the DLQ age-out process. The run must already be in
// dead_letter status; otherwise ErrRunConflict is returned. Returns
// ErrRunNotFound if the run does not exist.
func (q *Queries) UnmaskDLQRun(ctx context.Context, scope TenantScope, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UnmaskDLQRun")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("unmask dlq run: %w", err)
	}

	if err := q.requireRunsInScope(ctx, scope, runID); err != nil {
		return fmt.Errorf("unmask dlq run: %w", err)
	}

	// run-kinds: job, workflow, agent, external. The check above finds no pipeline run.
	tag, err := q.db.Exec(ctx,
		`UPDATE runs SET visible_until = NULL WHERE id = $1 AND state = 'dead_letter'`, runID)
	if err != nil {
		return fmt.Errorf("unmask dlq run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return q.deadLetterConflict(ctx, "unmask dlq run", runID)
	}
	return nil
}

// PurgeDLQRun hard-deletes a dead-letter run. Requires the caller to
// already hold the dlq:purge scope. Returns ErrRunNotFound if the run
// does not exist and ErrRunConflict if it is not in dead_letter status.
func (q *Queries) PurgeDLQRun(ctx context.Context, scope TenantScope, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeDLQRun")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("purge dlq run: %w", err)
	}

	if err := q.requireRunsInScope(ctx, scope, runID); err != nil {
		return fmt.Errorf("purge dlq run: %w", err)
	}

	var purged int64
	// run-kinds: job, workflow, agent, external. The check above finds no pipeline run.
	query := runDeleteSQL(`SELECT id FROM runs WHERE id = $1 AND state = 'dead_letter' FOR UPDATE`)
	if err := q.db.QueryRow(ctx, query, runID).Scan(&purged); err != nil {
		return fmt.Errorf("purge dlq run: %w", err)
	}
	if purged == 0 {
		return q.deadLetterConflict(ctx, "purge dlq run", runID)
	}
	return nil
}

// FirstReplayOf returns the first run that replays the run of the scope, or "" when there is none or the run is
// outside the scope. A pipeline run keeps what it repeats in a column of its own and is not found here.
func (q *Queries) FirstReplayOf(ctx context.Context, scope TenantScope, runID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FirstReplayOf")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return "", fmt.Errorf("find replay of run: %w", err)
	}
	args := sqlArgs{runID, projectID}
	query := `SELECT r.id::text FROM runs r JOIN runs original ON original.id = r.replay_of_run_id
		WHERE original.id = $1::uuid AND original.project_id = $2::uuid` + inEnvironment(&args, "original.environment_id", environmentID) + `
		  AND r.project_id = $2::uuid AND r.kind <> 'pipeline' AND ` + liveProject("$2") + `
		ORDER BY r.id LIMIT 1`
	var id string
	err = q.db.QueryRow(ctx, query, args...).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find replay of run: %w", err)
	}
	return id, nil
}
