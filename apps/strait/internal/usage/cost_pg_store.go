package usage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// querier is the subset of pgxpool.Pool and pgx.Tx that the usage queries
// use, so one helper serves both transactional and pool callers.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// CostPGStore implements Store with PostgreSQL via pgx.
type CostPGStore struct {
	pool *pgxpool.Pool
}

// NewCostPGStore creates the PostgreSQL store for run cost records and project budgets. It returns nil for a nil pool.
func NewCostPGStore(pool *pgxpool.Pool) *CostPGStore {
	if pool == nil {
		return nil
	}
	return &CostPGStore{pool: pool}
}

// Pool returns the underlying pool for stores that share the connection.
func (s *CostPGStore) Pool() *pgxpool.Pool { return s.pool }

func (s *CostPGStore) GetProjectOrgID(ctx context.Context, projectID string) (string, error) {
	var orgID *string
	err := s.pool.QueryRow(ctx, `
		SELECT org_ref_of(org_id) FROM projects WHERE id = $1
	`, projectID).Scan(&orgID)
	if errors.Is(err, pgx.ErrNoRows) {
		// A run can name a project that has no projects row (projects created
		// only through the internal API). It has no organization, so no cost.
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("getting project org_id: %w", err)
	}
	if orgID == nil {
		return "", nil
	}
	return *orgID, nil
}

func (s *CostPGStore) UpsertCostRecord(ctx context.Context, rec *CostRecord) error {
	return upsertCostRecord(ctx, s.pool, rec)
}

func (s *CostPGStore) RecordCostEvent(ctx context.Context, rec *CostRecord, idempotencyKey, executionMode string) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin record usage cost tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		INSERT INTO billing_cost_events (
			idempotency_key, org_id, project_id, period_date, execution_mode,
			compute_cost_microusd, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, idempotencyKey, rec.OrgID, rec.ProjectID, rec.PeriodDate, executionMode, rec.ComputeCostMicro, rec.CreatedAt)
	if err != nil {
		return false, fmt.Errorf("recording run cost event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}

	if err := upsertCostRecord(ctx, tx, rec); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit record usage cost tx: %w", err)
	}
	return true, nil
}

// upsertCostRecord adds the record's cost to usage_daily: compute cost under compute_cost
// and token cost under token_cost. The run count is not written here: runs are metered
// once, when the run is created.
func upsertCostRecord(ctx context.Context, q querier, rec *CostRecord) error {
	day := Day(rec.PeriodDate)
	for _, row := range []struct {
		meter  Meter
		amount int64
	}{
		{MeterComputeCost, rec.ComputeCostMicro},
		{MeterTokenCost, rec.UsageCostMicro},
	} {
		if row.amount <= 0 {
			continue
		}
		if err := (PGStore{}).Add(ctx, q, rec.ProjectID, row.meter, day, row.amount); err != nil {
			return fmt.Errorf("upserting usage cost: %w", err)
		}
	}
	return nil
}

func (s *CostPGStore) GetOrgCostForPeriod(ctx context.Context, orgID string, from, to time.Time) ([]CostRecord, error) {
	return s.getOrgCostForPeriod(ctx, orgID, from, to, 0)
}

func (s *CostPGStore) GetOrgCostForPeriodLimited(ctx context.Context, orgID string, from, to time.Time, limit int) ([]CostRecord, error) {
	if limit <= 0 {
		return nil, errors.New("usage period limit must be positive")
	}
	return s.getOrgCostForPeriod(ctx, orgID, from, to, limit)
}

func (s *CostPGStore) getOrgCostForPeriod(ctx context.Context, orgID string, from, to time.Time, limit int) ([]CostRecord, error) {
	endExclusive := to.AddDate(0, 0, 1)
	query := `
		WITH run_counts AS (
			SELECT org_ref_of(p.org_id) AS org_id,
				jr.project_id,
				DATE(jr.created_at) AS period_date,
				COUNT(*)::bigint AS runs_count,
				0::bigint AS compute_cost_microusd,
				0::bigint AS usage_tokens_total,
				0::bigint AS usage_cost_microusd,
				MIN(jr.created_at) AS created_at,
				MAX(jr.created_at) AS updated_at
			FROM job_runs jr
			JOIN projects p ON p.id = jr.project_id
			WHERE p.org_id = org_id_of($1)
			  AND jr.created_at >= $2
			  AND jr.created_at < $3
			GROUP BY p.org_id, jr.project_id, DATE(jr.created_at)
			), recorded_compute AS (
				SELECT org_ref_of(p.org_id) AS org_id,
					ud.project_id,
					ud.day AS period_date,
					0::bigint AS runs_count,
					COALESCE(SUM(ud.amount) FILTER (WHERE ud.meter = 'compute_cost'), 0)::bigint AS compute_cost_microusd,
					0::bigint AS usage_tokens_total,
					COALESCE(SUM(ud.amount) FILTER (WHERE ud.meter = 'token_cost'), 0)::bigint AS usage_cost_microusd,
					MIN(ud.created_at) AS created_at,
					MAX(ud.updated_at) AS updated_at
				FROM usage_daily ud
				JOIN projects p ON p.id = ud.project_id
				WHERE p.org_id = org_id_of($1)
				  AND ud.meter IN ('compute_cost', 'token_cost')
				  AND ud.day >= $2::date
				  AND ud.day < $3::date
				GROUP BY p.org_id, ud.project_id, ud.day
			)
			SELECT '' AS id,
				org_id,
			project_id,
			period_date,
			SUM(runs_count) AS runs_count,
			SUM(compute_cost_microusd) AS compute_cost_microusd,
			SUM(usage_tokens_total) AS usage_tokens_total,
			SUM(usage_cost_microusd) AS usage_cost_microusd,
			MIN(created_at) AS created_at,
			MAX(updated_at) AS updated_at
			FROM (
				SELECT * FROM run_counts
				UNION ALL
				SELECT * FROM recorded_compute
			) usage
		GROUP BY org_id, project_id, period_date
		ORDER BY period_date ASC`
	args := []any{orgID, from, endExclusive}
	if limit > 0 {
		query += `
		LIMIT $4`
		args = append(args, limit)
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("getting org usage for period: %w", err)
	}
	defer rows.Close()
	return scanCostRecords(rows)
}

func (s *CostPGStore) GetProjectBudget(ctx context.Context, projectID string) (int64, string, error) {
	var budget int64
	var action string
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(monthly_budget_microusd, -1), COALESCE(budget_action, 'notify')
		FROM project_settings
		WHERE project_id = $1
	`, projectID).Scan(&budget, &action)
	if errors.Is(err, pgx.ErrNoRows) {
		return -1, "notify", nil
	}
	if err != nil {
		return -1, "notify", fmt.Errorf("getting project budget: %w", err)
	}
	return budget, action, nil
}

func (s *CostPGStore) SetProjectBudget(ctx context.Context, projectID string, budgetMicro int64, action string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO project_settings (project_id, monthly_budget_microusd, budget_action)
		VALUES ($1, $2, $3)
		ON CONFLICT (project_id) DO UPDATE
		SET monthly_budget_microusd = EXCLUDED.monthly_budget_microusd,
		    budget_action = EXCLUDED.budget_action
	`, projectID, budgetMicro, action)
	if err != nil {
		return fmt.Errorf("setting project budget: %w", err)
	}
	return nil
}

func (s *CostPGStore) GetProjectPeriodSpend(ctx context.Context, projectID string, from time.Time) (int64, error) {
	var sum int64
	err := s.pool.QueryRow(ctx, `
		SELECT LEAST(COALESCE(SUM(amount), 0), 9223372036854775807)::bigint
		FROM usage_daily
		WHERE project_id = $1 AND meter = 'compute_cost' AND day >= $2
	`, projectID, Day(from)).Scan(&sum)
	if err != nil {
		return 0, fmt.Errorf("summing project period spend: %w", err)
	}
	return sum, nil
}

func scanCostRecords(rows pgx.Rows) ([]CostRecord, error) {
	var records []CostRecord
	for rows.Next() {
		var r CostRecord
		if err := rows.Scan(
			&r.ID, &r.OrgID, &r.ProjectID, &r.PeriodDate,
			&r.RunsCount, &r.ComputeCostMicro, &r.UsageTokensTotal, &r.UsageCostMicro,
			&r.CreatedAt, &r.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning usage record: %w", err)
		}
		records = append(records, r)
	}
	return records, rows.Err()
}
