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

// CreateRunResourceSnapshot records a point-in-time resource utilization snapshot for a run.
func (q *Queries) CreateRunResourceSnapshot(ctx context.Context, snapshot *domain.RunResourceSnapshot) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRunResourceSnapshot")
	defer span.End()

	if snapshot.ID == "" {
		snapshot.ID = domain.NewIDString()
	}

	query := `
		INSERT INTO run_resource_snapshots (id, run_id, cpu_percent, memory_mb, memory_limit_mb, network_rx_bytes, network_tx_bytes)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING created_at`

	err := q.db.QueryRow(ctx, query,
		snapshot.ID,
		snapshot.RunID,
		snapshot.CPUPercent,
		snapshot.MemoryMB,
		snapshot.MemoryLimitMB,
		snapshot.NetworkRxBytes,
		snapshot.NetworkTxBytes,
	).Scan(&snapshot.CreatedAt)
	if err != nil {
		return fmt.Errorf("create run resource snapshot: %w", err)
	}

	return nil
}

// IsActiveRunInDebugMode reports whether the debug mode of a running or waiting run is on, which is when
// its resource samples are stored. It refuses a caller that does not hold the attempt, as the write
// of a sample does.
func (q *Queries) IsActiveRunInDebugMode(ctx context.Context, scope ProjectScope, runID string, attempt int) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.IsActiveRunInDebugMode")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("read debug mode of active run: %w", err)
	}
	var debugMode bool
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	err = q.db.QueryRow(ctx, `
		SELECT jr.debug_mode FROM runs jr
		WHERE jr.id = $1
		  AND jr.attempt = $2
		  AND jr.state IN ('running', 'waiting') AND `+runHeldClaim("jr", 3)+`
		  AND `+runOfProject("jr", 4), runID, attempt, runClaimParam(ctx, runID), projectID).Scan(&debugMode)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, q.refusedRunTokenWrite(ctx, scope, runID, attempt)
	}
	if err != nil {
		return false, fmt.Errorf("read debug mode of active run: %w", err)
	}
	return debugMode, nil
}

func (q *Queries) CreateRunResourceSnapshotForActiveRun(ctx context.Context, scope ProjectScope, snapshot *domain.RunResourceSnapshot, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRunResourceSnapshotForActiveRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create active run resource snapshot: %w", err)
	}

	if snapshot.ID == "" {
		snapshot.ID = domain.NewIDString()
	}

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	query := `
		WITH active_run AS (
			SELECT jr.id
			FROM runs jr
			WHERE jr.id = $2
			  AND jr.attempt = $8
			  AND jr.state IN ('running', 'waiting') AND ` + runHeldClaim("jr", 9) + `
			  AND ` + runOfProject("jr", 10) + `
			FOR UPDATE OF jr
		)
		INSERT INTO run_resource_snapshots (id, run_id, cpu_percent, memory_mb, memory_limit_mb, network_rx_bytes, network_tx_bytes)
		SELECT $1, id, $3, $4, $5, $6, $7
		FROM active_run
		RETURNING created_at`

	err = q.db.QueryRow(ctx, query,
		snapshot.ID,
		snapshot.RunID,
		snapshot.CPUPercent,
		snapshot.MemoryMB,
		snapshot.MemoryLimitMB,
		snapshot.NetworkRxBytes,
		snapshot.NetworkTxBytes,
		attempt,
		runClaimParam(ctx, snapshot.RunID),
		projectID,
	).Scan(&snapshot.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return q.refusedRunTokenWrite(ctx, scope, snapshot.RunID, attempt)
		}
		return fmt.Errorf("create active run resource snapshot: %w", err)
	}

	return nil
}

// ListRunResourceSnapshots returns resource snapshots for a run, optionally filtered by time range.
func (q *Queries) ListRunResourceSnapshots(ctx context.Context, runID string, from, to *time.Time, limit int) ([]domain.RunResourceSnapshot, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunResourceSnapshots")
	defer span.End()

	base := `
		SELECT id, run_id, cpu_percent, memory_mb, memory_limit_mb, network_rx_bytes, network_tx_bytes, created_at
		FROM run_resource_snapshots
		WHERE run_id = $1`

	args := []any{runID}
	param := 2

	if from != nil {
		base += fmt.Sprintf(" AND created_at >= $%d", param)
		args = append(args, *from)
		param++
	}

	if to != nil {
		base += fmt.Sprintf(" AND created_at <= $%d", param)
		args = append(args, *to)
		param++
	}

	base += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d", param)
	args = append(args, limit)

	rows, err := q.db.Query(ctx, base, args...)
	if err != nil {
		return nil, fmt.Errorf("list run resource snapshots: %w", err)
	}
	defer rows.Close()

	snapshots := make([]domain.RunResourceSnapshot, 0, limit)
	for rows.Next() {
		s, err := scanRunResourceSnapshot(rows)
		if err != nil {
			return nil, fmt.Errorf("scan run resource snapshot: %w", err)
		}
		snapshots = append(snapshots, *s)
	}

	return snapshots, rows.Err()
}

func scanRunResourceSnapshot(row scanTarget) (*domain.RunResourceSnapshot, error) {
	var s domain.RunResourceSnapshot
	if err := row.Scan(
		&s.ID, &s.RunID, &s.CPUPercent, &s.MemoryMB, &s.MemoryLimitMB,
		&s.NetworkRxBytes, &s.NetworkTxBytes, &s.CreatedAt,
	); err != nil {
		return nil, err
	}
	return &s, nil
}
