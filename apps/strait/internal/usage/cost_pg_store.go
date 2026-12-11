package usage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/domain"
	"strait/internal/store"
)

// querier is the subset of pgxpool.Pool and pgx.Tx that the usage queries
// use, so one helper serves both transactional and pool callers.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// CostDB is what the cost store reads and writes through: one pool, or the
// scoped pools that follow the caller's context.
type CostDB interface {
	store.DBTX
	store.TxBeginner
}

// CostPGStore implements Store with PostgreSQL via pgx.
type CostPGStore struct {
	pool CostDB
}

// NewCostPGStore creates the PostgreSQL store for run cost records. It returns nil for a nil pool.
func NewCostPGStore(db CostDB) *CostPGStore {
	if pool, isPool := db.(*pgxpool.Pool); db == nil || (isPool && pool == nil) {
		return nil
	}
	return &CostPGStore{pool: db}
}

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

// ListOwedRunCosts lists the finished runs whose cost has been owed for longer than grace.
func (s *CostPGStore) ListOwedRunCosts(ctx context.Context, system store.SystemScope, grace time.Duration, limit int) ([]store.OwedRunCost, error) {
	return store.New(s.pool).ListOwedRunCosts(ctx, system, grace, limit)
}

// OrgFromProject marks the store as one that takes an organization the record leaves out from
// the run's project, as the statement that writes the ledger row does.
func (s *CostPGStore) OrgFromProject() {}

// RecordCostEvent records a run's cost once for idempotencyKey, with its meter, its
// reservation settled, and the budgets it used up announced.
//
// The transaction names the run's project when it begins, which costs no statement of its
// own, so none of its writes has to name the project again. A caller that holds a wider scope
// is narrowed to the run's project here: every statement of the cost is about that project,
// and an organization's totals are read through the organization scope the store opens for it.
func (s *CostPGStore) RecordCostEvent(ctx context.Context, rec *CostRecord, idempotencyKey, executionMode string) (bool, error) {
	ctx = store.ProjectScopedContext(ctx, rec.ProjectID)
	budgets := NewBudgets(NewPGBudgetStore(store.New(s.pool)), nil)
	recorded, err := budgets.recordRunPrice(ctx, rec.ProjectID, domain.CostCharge{
		Key: idempotencyKey, OrganizationID: rec.OrgID, RunID: rec.RunID, ExecutionMode: executionMode,
		AmountMicroUSD: rec.ComputeCostMicro, TokenMicroUSD: rec.UsageCostMicro, At: rec.CreatedAt,
	})
	if err != nil {
		return false, fmt.Errorf("recording run cost event: %w", err)
	}
	return recorded, nil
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
				0::bigint AS reported_cost_microusd,
				MIN(jr.created_at) AS created_at,
				MAX(jr.created_at) AS updated_at
			FROM runs jr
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
					COALESCE(SUM(ud.amount) FILTER (WHERE ud.meter = 'reported_cost'), 0)::bigint AS reported_cost_microusd,
					MIN(ud.created_at) AS created_at,
					MAX(ud.updated_at) AS updated_at
				FROM usage_daily ud
				JOIN projects p ON p.id = ud.project_id
				WHERE p.org_id = org_id_of($1)
				  AND ud.meter IN ('compute_cost', 'token_cost', 'reported_cost')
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
			SUM(reported_cost_microusd) AS reported_cost_microusd,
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

func scanCostRecords(rows pgx.Rows) ([]CostRecord, error) {
	var records []CostRecord
	for rows.Next() {
		var r CostRecord
		if err := rows.Scan(
			&r.ID, &r.OrgID, &r.ProjectID, &r.PeriodDate,
			&r.RunsCount, &r.ComputeCostMicro, &r.UsageTokensTotal, &r.UsageCostMicro, &r.ReportedCostMicro,
			&r.CreatedAt, &r.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning usage record: %w", err)
		}
		records = append(records, r)
	}
	return records, rows.Err()
}
