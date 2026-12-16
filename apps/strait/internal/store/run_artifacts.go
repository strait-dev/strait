package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

func (q *Queries) CreateRunCheckpoint(ctx context.Context, checkpoint *domain.RunCheckpoint) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRunCheckpoint")
	defer span.End()

	if checkpoint.ID == "" {
		checkpoint.ID = domain.NewIDString()
	}
	if checkpoint.Source == "" {
		checkpoint.Source = "sdk"
	}

	err := q.WithTxQueries(ctx, func(txQ *Queries) error {
		return txQ.createRunCheckpointLocked(ctx, checkpoint, "", 0)
	})
	if err != nil {
		return fmt.Errorf("create run checkpoint: %w", err)
	}

	return nil
}

func (q *Queries) CreateRunCheckpointForActiveRun(ctx context.Context, scope ProjectScope, checkpoint *domain.RunCheckpoint, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRunCheckpointForActiveRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create active run checkpoint: %w", err)
	}

	if checkpoint.ID == "" {
		checkpoint.ID = domain.NewIDString()
	}
	if checkpoint.Source == "" {
		checkpoint.Source = "sdk"
	}

	err = q.WithTxQueries(ctx, func(txQ *Queries) error {
		return txQ.createRunCheckpointLocked(ctx, checkpoint, projectID, attempt)
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return q.refusedRunTokenWrite(ctx, scope, checkpoint.RunID, attempt)
		}
		return fmt.Errorf("create active run checkpoint: %w", err)
	}

	return nil
}

func (q *Queries) createRunCheckpointLocked(ctx context.Context, checkpoint *domain.RunCheckpoint, projectID string, attempt int) error {
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	lockQuery := `
		SELECT id
		FROM runs
		WHERE id = $1
		FOR UPDATE`
	args := []any{checkpoint.RunID}
	if projectID != "" {
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		lockQuery = `
			SELECT jr.id
			FROM runs jr
			WHERE jr.id = $1
			  AND jr.attempt = $2
			  AND jr.state IN ('running', 'waiting') AND ` + runHeldClaim("jr", 3) + `
			  AND ` + runOfProject("jr", 4) + `
			FOR UPDATE OF jr`
		args = append(args, attempt, runClaimParam(ctx, checkpoint.RunID), projectID)
	}

	var lockedRunID string
	if err := q.db.QueryRow(ctx, lockQuery, args...).Scan(&lockedRunID); err != nil {
		return err
	}

	query := `
		WITH next_seq AS (
			SELECT COALESCE(MAX(sequence), 0) + 1 AS seq
			FROM run_checkpoints
			WHERE run_id = $1
		)
		INSERT INTO run_checkpoints (id, run_id, sequence, source, state)
		VALUES ($2, $1, (SELECT seq FROM next_seq), $3, $4)
		RETURNING sequence, created_at`

	return q.db.QueryRow(
		ctx,
		query,
		checkpoint.RunID,
		checkpoint.ID,
		checkpoint.Source,
		dbscan.NilIfEmptyRawMessage(checkpoint.State),
	).Scan(&checkpoint.Sequence, &checkpoint.CreatedAt)
}

func (q *Queries) ListRunCheckpoints(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunCheckpoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunCheckpoints")
	defer span.End()

	if limit <= 0 {
		limit = 50
	}

	query := `
		SELECT id, run_id, sequence, source, state, created_at
		FROM run_checkpoints
		WHERE run_id = $1`

	args := sqlArgs{runID}
	query += keysetAfterRank(&args, cursor, "sequence", "created_at", newestFirst, func(id string) string {
		return "SELECT sequence FROM run_checkpoints WHERE run_id = $1 AND id = " + id
	})
	query += " ORDER BY sequence DESC LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list run checkpoints: %w", err)
	}
	defer rows.Close()

	checkpoints := make([]domain.RunCheckpoint, 0)
	for rows.Next() {
		cp, scanErr := scanRunCheckpoint(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list run checkpoints scan: %w", scanErr)
		}
		checkpoints = append(checkpoints, *cp)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list run checkpoints rows: %w", err)
	}

	return checkpoints, nil
}

func (q *Queries) GetLatestCheckpoint(ctx context.Context, runID string) (*domain.RunCheckpoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLatestCheckpoint")
	defer span.End()

	return q.getLatestCheckpoint(ctx, runID, "")
}

// GetLatestCheckpointScoped is GetLatestCheckpoint for a run of the project.
func (q *Queries) GetLatestCheckpointScoped(ctx context.Context, scope ProjectScope, runID string) (*domain.RunCheckpoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLatestCheckpointScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get latest checkpoint: %w", err)
	}
	return q.getLatestCheckpoint(ctx, runID, projectID)
}

//nolint:gocritic // unnamed results are clear from the signature.
func latestCheckpointQuery(runID, projectID string) (string, []any) {
	args := sqlArgs{runID}
	query := `
		SELECT id, run_id, sequence, source, state, created_at
		FROM run_checkpoints
		WHERE run_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		query += ` AND EXISTS (SELECT 1 FROM runs r WHERE r.id = run_checkpoints.run_id AND r.project_id = ` +
			project + ` AND ` + liveProject(project) + `)`
	}
	query += `
		ORDER BY sequence DESC
		LIMIT 1`
	return query, []any(args)
}

// getLatestCheckpoint reads the newest checkpoint of a run. A projectID holds the run to that project.
func (q *Queries) getLatestCheckpoint(ctx context.Context, runID, projectID string) (*domain.RunCheckpoint, error) {
	query, args := latestCheckpointQuery(runID, projectID)

	row := q.db.QueryRow(ctx, query, args...)
	cp, err := scanRunCheckpoint(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get latest checkpoint: %w", err)
	}

	return cp, nil
}

func (q *Queries) UpsertRunOutput(ctx context.Context, output *domain.RunOutput) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertRunOutput")
	defer span.End()

	if output.ID == "" {
		output.ID = domain.NewIDString()
	}

	query := `
		WITH inserted AS (
			INSERT INTO run_outputs (id, run_id, output_key, schema, value)
			VALUES ($1, $2, $3, $4::jsonb, $5::jsonb)
			ON CONFLICT (run_id, output_key) DO NOTHING
			RETURNING id, created_at
		),
		updated AS (
			UPDATE run_outputs
			SET schema = $4::jsonb,
			    value = $5::jsonb,
			    created_at = NOW()
			WHERE run_id = $2
			  AND output_key = $3
			  AND NOT EXISTS (SELECT 1 FROM inserted)
			  AND (
			      schema IS DISTINCT FROM $4::jsonb
			      OR value IS DISTINCT FROM $5::jsonb
			  )
			RETURNING id, created_at
		),
		selected AS (
			SELECT id, created_at FROM inserted
			UNION ALL
			SELECT id, created_at FROM updated
			UNION ALL
			SELECT id, created_at
			FROM run_outputs
			WHERE run_id = $2
			  AND output_key = $3
			  AND NOT EXISTS (SELECT 1 FROM inserted)
			  AND NOT EXISTS (SELECT 1 FROM updated)
		)
		SELECT id, created_at FROM selected LIMIT 1`

	err := q.db.QueryRow(
		ctx,
		query,
		output.ID,
		output.RunID,
		output.OutputKey,
		dbscan.NilIfEmptyRawMessage(output.Schema),
		dbscan.NilIfEmptyRawMessage(output.Value),
	).Scan(&output.ID, &output.CreatedAt)
	if err != nil {
		return fmt.Errorf("upsert run output: %w", err)
	}

	return nil
}

//nolint:maintidx // One statement that checks the run and upserts the output.
func (q *Queries) UpsertRunOutputForActiveRun(ctx context.Context, scope ProjectScope, output *domain.RunOutput, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertRunOutputForActiveRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("upsert active run output: %w", err)
	}

	if output.ID == "" {
		output.ID = domain.NewIDString()
	}

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	query := `
		WITH active_run AS MATERIALIZED (
			SELECT jr.id
			FROM runs jr
			WHERE jr.id = $2
			  AND jr.attempt = $6
			  AND jr.state IN ('running', 'waiting') AND ` + runHeldClaim("jr", 7) + `
			  AND ` + runOfProject("jr", 8) + `
			FOR UPDATE OF jr
		),
		inserted AS (
			INSERT INTO run_outputs (id, run_id, output_key, schema, value)
			SELECT $1, id, $3, $4::jsonb, $5::jsonb
			FROM active_run
			ON CONFLICT (run_id, output_key) DO NOTHING
			RETURNING id, created_at
		),
		updated AS (
			UPDATE run_outputs
			SET schema = $4::jsonb,
			    value = $5::jsonb,
			    created_at = NOW()
			WHERE run_id = $2
			  AND output_key = $3
			  AND EXISTS (SELECT 1 FROM active_run)
			  AND NOT EXISTS (SELECT 1 FROM inserted)
			  AND (
			      schema IS DISTINCT FROM $4::jsonb
			      OR value IS DISTINCT FROM $5::jsonb
			  )
			RETURNING id, created_at
		),
		selected AS (
			SELECT id, created_at FROM inserted
			UNION ALL
			SELECT id, created_at FROM updated
			UNION ALL
			SELECT id, created_at
			FROM run_outputs
			WHERE run_id = $2
			  AND output_key = $3
			  AND EXISTS (SELECT 1 FROM active_run)
			  AND NOT EXISTS (SELECT 1 FROM inserted)
			  AND NOT EXISTS (SELECT 1 FROM updated)
		)
		SELECT EXISTS(SELECT 1 FROM active_run),
		       COALESCE((SELECT id::text FROM selected LIMIT 1), ''),
		       (SELECT created_at FROM selected LIMIT 1)`

	var active bool
	var outputID string
	var createdAt *time.Time
	err = q.db.QueryRow(ctx, query, output.ID, output.RunID, output.OutputKey, dbscan.NilIfEmptyRawMessage(output.Schema), dbscan.NilIfEmptyRawMessage(output.Value), attempt, runClaimParam(ctx, output.RunID), projectID).Scan(&active, &outputID, &createdAt)
	if err != nil {
		return fmt.Errorf("upsert active run output: %w", err)
	}
	if !active {
		return q.refusedRunTokenWrite(ctx, scope, output.RunID, attempt)
	}
	if outputID != "" {
		output.ID = outputID
	}
	if createdAt != nil {
		output.CreatedAt = *createdAt
	}
	return nil
}

func (q *Queries) ListRunOutputs(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunOutputs")
	defer span.End()

	query := `
		SELECT id, run_id, output_key, schema, value, created_at
		FROM run_outputs
		WHERE run_id = $1`

	args := sqlArgs{runID}
	query += keysetAfterRank(&args, cursor, "output_key", "created_at", oldestFirst, func(id string) string {
		return "SELECT output_key FROM run_outputs WHERE run_id = $1 AND id = " + id
	})
	query += " ORDER BY output_key ASC LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list run outputs: %w", err)
	}
	defer rows.Close()

	outputs := make([]domain.RunOutput, 0)
	for rows.Next() {
		o, scanErr := scanRunOutput(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list run outputs scan: %w", scanErr)
		}
		outputs = append(outputs, *o)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list run outputs rows: %w", err)
	}

	return outputs, nil
}

func scanRunCheckpoint(scanner scanTarget) (*domain.RunCheckpoint, error) {
	var cp domain.RunCheckpoint
	var state []byte
	err := scanner.Scan(&cp.ID, &cp.RunID, &cp.Sequence, &cp.Source, &state, &cp.CreatedAt)
	if err != nil {
		return nil, err
	}
	if state != nil {
		cp.State = json.RawMessage(state)
	}
	return &cp, nil
}

func scanRunOutput(scanner scanTarget) (*domain.RunOutput, error) {
	var output domain.RunOutput
	var schema []byte
	var value []byte
	err := scanner.Scan(&output.ID, &output.RunID, &output.OutputKey, &schema, &value, &output.CreatedAt)
	if err != nil {
		return nil, err
	}
	if schema != nil {
		output.Schema = json.RawMessage(schema)
	}
	if value != nil {
		output.Value = json.RawMessage(value)
	}
	return &output, nil
}
