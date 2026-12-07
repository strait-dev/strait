package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
)

// Schedule fire claims live in idempotency_keys under (project_id, key). The
// functions here join the transaction bound to ctx, however the Queries value
// was built, so a claim commits only together with the work it stands for.

func bindCronFireScope(ctx context.Context, projectID string) (string, error) {
	scope, err := NewProjectScope(projectID)
	if err != nil {
		return "", err
	}
	projectID, _, err = bindScope(ctx, scope)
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

// CronWorkflowRunExists reports whether a cron workflow run already carries the
// fire key, which is how a replayed workflow fire avoids a second run. The
// unique index on that key refuses the second run of two fires that both find
// none.
func (q *Queries) CronWorkflowRunExists(ctx context.Context, projectID, workflowID, key string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CronWorkflowRunExists")
	defer span.End()

	var exists bool
	if err := q.cronFireQueries(ctx).db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM workflow_runs
			WHERE workflow_id = $1 AND project_id = $2 AND triggered_by = 'cron'
			  AND tags ->> 'cron_fire_key' = $3
		)`,
		workflowID, projectID, key,
	).Scan(&exists); err != nil {
		return false, fmt.Errorf("look up cron workflow run: %w", err)
	}
	return exists, nil
}

// CancelRunsReplacedByCronFire cancels the job's other active runs, and every unfinished run
// below them, for the cancel_running overlap policy. Inside a fire transaction it uses a
// savepoint, so both cancels commit with the new run and a failed one still lets that run commit.
func (q *Queries) CancelRunsReplacedByCronFire(ctx context.Context, jobID, replacementRunID, reason string) ([]CanceledRun, error) {
	tx, ok := TxFromContext(ctx)
	if !ok {
		var canceled []CanceledRun
		err := q.withTx(ctx, func(txQ *Queries) error {
			var err error
			canceled, err = txQ.cancelReplacedRuns(ctx, jobID, replacementRunID, reason)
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
	canceled, err := q.withDB(savepoint).cancelReplacedRuns(ContextWithTx(ctx, savepoint), jobID, replacementRunID, reason)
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

func (q *Queries) cancelReplacedRuns(ctx context.Context, jobID, replacementRunID, reason string) ([]CanceledRun, error) {
	canceled, err := q.CancelActiveRunsForJobExcept(ctx, jobID, replacementRunID, reason)
	if err != nil || len(canceled) == 0 {
		return canceled, err
	}
	parentIDs := lo.Map(canceled, func(run CanceledRun, _ int) string { return run.ID })
	if _, err := q.cancelDescendantsOf(ctx, parentIDs, time.Now().UTC(), "parent canceled by cron overlap policy"); err != nil {
		return nil, err
	}
	return canceled, nil
}
