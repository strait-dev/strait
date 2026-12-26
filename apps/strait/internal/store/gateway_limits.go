package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

const gatewayLimitColumns = `COALESCE(max_workers, 0), COALESCE(max_workers_per_key, 0),
	COALESCE(worker_messages_per_second, 0), COALESCE(serve_callbacks_per_second, 0)`

func gatewayLimitTargets(s *domain.GatewayLimitSettings) []any {
	return []any{&s.MaxWorkers, &s.MaxWorkersPerKey, &s.WorkerMessagesPerSecond, &s.ServeCallbacksPerSecond}
}

// GetGatewayLimits returns the gateway limits in the project's settings. A limit
// the settings do not name is zero.
func (q *Queries) GetGatewayLimits(ctx context.Context, scope ProjectScope) (domain.GatewayLimitSettings, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetGatewayLimits")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.GatewayLimitSettings{}, fmt.Errorf("get gateway limits: %w", err)
	}
	var settings domain.GatewayLimitSettings
	err = q.db.QueryRow(ctx, `SELECT `+gatewayLimitColumns+` FROM project_settings WHERE project_id = $1`, projectID).
		Scan(gatewayLimitTargets(&settings)...)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return domain.GatewayLimitSettings{}, fmt.Errorf("get gateway limits: %w", err)
	}
	return settings, nil
}

// ListGatewayLimits is GetGatewayLimits for many projects in one statement. A
// project that changed no setting is absent.
func (q *Queries) ListGatewayLimits(ctx context.Context, system SystemScope, projectIDs []string) (map[string]domain.GatewayLimitSettings, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListGatewayLimits")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list gateway limits: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT project_id::text, `+gatewayLimitColumns+`
		FROM project_settings WHERE project_id = ANY($1::uuid[])`, projectIDs)
	if err != nil {
		return nil, fmt.Errorf("list gateway limits: %w", err)
	}
	limits := make(map[string]domain.GatewayLimitSettings)
	var projectID string
	var settings domain.GatewayLimitSettings
	if _, err := pgx.ForEachRow(rows, append([]any{&projectID}, gatewayLimitTargets(&settings)...), func() error {
		limits[projectID] = settings
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list gateway limits: %w", err)
	}
	return limits, nil
}
