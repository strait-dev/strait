package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

var (
	// ErrCostBudgetNotFound means the scope has no such cost budget.
	ErrCostBudgetNotFound = errors.New("cost budget not found")
	// ErrCostBudgetExists means the scope already has a cost budget for the period.
	ErrCostBudgetExists = errors.New("a cost budget of this scope and period already exists")
	// ErrCostOrganizationNotFound means no organization has the reference the scope names.
	ErrCostOrganizationNotFound = errors.New("organization not found")
)

const costBudgetColumns = `b.id::text, COALESCE(org_ref_of(b.org_id), ''), COALESCE(b.project_id::text, ''),
	b.scope_kind, COALESCE(b.scope_id::text, ''), b.period, b.limit_microusd, b.on_breach, b.created_at, b.updated_at`

func scanCostBudget(row pgx.Row) (domain.CostBudget, error) {
	var b domain.CostBudget
	err := row.Scan(&b.ID, &b.OrganizationID, &b.ProjectID, &b.Scope, &b.ScopeID, &b.Period,
		&b.LimitMicroUSD, &b.OnBreach, &b.CreatedAt, &b.UpdatedAt)
	return b, err
}

func (q *Queries) listCostBudgets(ctx context.Context, where string, args ...any) ([]domain.CostBudget, error) {
	rows, err := q.db.Query(ctx, `SELECT `+costBudgetColumns+` FROM cost_budgets b WHERE `+where+` ORDER BY b.id`, args...)
	if err != nil {
		return nil, err
	}
	return collectCostBudgets(rows)
}

func collectCostBudgets(rows pgx.Rows) ([]domain.CostBudget, error) {
	defer rows.Close()
	var out []domain.CostBudget
	for rows.Next() {
		b, err := scanCostBudget(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// touchProjectSettings moves the settings version, so the cached quota that carries the
// project's daily budget is read again.
func (q *Queries) touchProjectSettings(ctx context.Context, projectID string) error {
	q = q.boundTo(projectID)
	_, err := q.db.Exec(ctx, `
		INSERT INTO project_settings (project_id) VALUES ($1)
		ON CONFLICT (project_id) DO UPDATE SET updated_at = now()`, projectID)
	return err
}

// UpsertCostBudget creates the project, job or agent budget for its period, or changes the
// limit and action of the one there is. A job budget needs a job of the project.
func (q *Queries) UpsertCostBudget(ctx context.Context, scope ProjectScope, budget domain.CostBudget) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertCostBudget")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("upsert cost budget: %w", err)
	}
	var scopeID *string
	if budget.ScopeID != "" {
		scopeID = &budget.ScopeID
	}
	var saved domain.CostBudget
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if err := q.requireWritableProject(ctx, projectID); err != nil {
			return err
		}
		saved, err = scanCostBudget(q.db.QueryRow(ctx, `
			INSERT INTO cost_budgets AS b (project_id, scope_kind, scope_id, period, limit_microusd, on_breach)
			SELECT $1::uuid, $2::text, $3::uuid, $4::text, $5::bigint, $6::text
			WHERE $2::text <> 'job' OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = $3::uuid AND j.project_id = $1::uuid)
			ON CONFLICT ON CONSTRAINT cost_budgets_owner_period_key DO UPDATE
			SET limit_microusd = EXCLUDED.limit_microusd, on_breach = EXCLUDED.on_breach, updated_at = now()
			RETURNING `+costBudgetColumns,
			projectID, string(budget.Scope), scopeID, string(budget.Period), budget.LimitMicroUSD, string(budget.OnBreach)))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrJobNotFound
		}
		if err != nil {
			return err
		}
		return q.touchProjectSettings(ctx, projectID)
	})
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("upsert cost budget: %w", err)
	}
	return saved, nil
}

// ListCostBudgets returns the project's own budgets. Organization budgets are not among them.
func (q *Queries) ListCostBudgets(ctx context.Context, scope ProjectScope) ([]domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCostBudgets")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list cost budgets: %w", err)
	}
	budgets, err := q.listCostBudgets(ctx, `b.project_id = $1`, projectID)
	if err != nil {
		return nil, fmt.Errorf("list cost budgets: %w", err)
	}
	return budgets, nil
}

// DeleteCostBudget removes one of the project's budgets.
func (q *Queries) DeleteCostBudget(ctx context.Context, scope ProjectScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteCostBudget")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete cost budget: %w", err)
	}
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		// A budget goes with its counter and the shards of it that costs are counting into, so
		// it goes when no cost is being counted: costs hold the owner's seed lock shared.
		if _, err := q.db.Exec(ctx,
			`SELECT pg_advisory_xact_lock(cost_budget_seed_key(cost_budget_owner($1::uuid)))`, projectID); err != nil {
			return err
		}
		tag, err := q.db.Exec(ctx, `DELETE FROM cost_budgets WHERE project_id = $1 AND id = $2`, projectID, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrCostBudgetNotFound
		}
		return q.touchProjectSettings(ctx, projectID)
	})
	if err != nil {
		return fmt.Errorf("delete cost budget: %w", err)
	}
	return nil
}

// UpsertOrgCostBudget creates the organization's budget for its period, or changes the one
// there is.
func (q *Queries) UpsertOrgCostBudget(ctx context.Context, scope OrgScope, budget domain.CostBudget) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertOrgCostBudget")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return domain.CostBudget{}, fmt.Errorf("upsert organization cost budget: %w", err)
	}
	saved, err := q.writeOrgCostBudget(ctx, `
		INSERT INTO cost_budgets AS b (org_id, scope_kind, period, limit_microusd, on_breach)
		SELECT o.id, 'organization', $2::text, $3::bigint, $4::text
		FROM organizations o WHERE o.external_ref = $1
		ON CONFLICT ON CONSTRAINT cost_budgets_owner_period_key DO UPDATE
		SET limit_microusd = EXCLUDED.limit_microusd, on_breach = EXCLUDED.on_breach, updated_at = now()
		RETURNING `+costBudgetColumns,
		scope.OrgID(), string(budget.Period), budget.LimitMicroUSD, string(budget.OnBreach))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.CostBudget{}, fmt.Errorf("upsert organization cost budget: %w", ErrCostOrganizationNotFound)
	}
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("upsert organization cost budget: %w", err)
	}
	return saved, nil
}

// ListOrgCostBudgets returns the organization's own budgets.
func (q *Queries) ListOrgCostBudgets(ctx context.Context, scope OrgScope) ([]domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOrgCostBudgets")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return nil, fmt.Errorf("list organization cost budgets: %w", err)
	}
	budgets, err := q.listCostBudgets(ctx, `b.org_id = org_id_of($1)`, scope.OrgID())
	if err != nil {
		return nil, fmt.Errorf("list organization cost budgets: %w", err)
	}
	return budgets, nil
}

// DeleteOrgCostBudget removes one of the organization's budgets. Another organization's
// budget is not found.
func (q *Queries) DeleteOrgCostBudget(ctx context.Context, scope OrgScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteOrgCostBudget")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return fmt.Errorf("delete organization cost budget: %w", err)
	}
	// The owner's seed lock is taken in the statement, so that the budget goes with its counter
	// and shards when no cost is being counted into them: costs hold it shared.
	var deleted int64
	err := q.acrossOrganization(ctx, func(ctx context.Context, q *Queries) error {
		tag, err := q.db.Exec(ctx, `
			WITH locked AS MATERIALIZED (SELECT pg_advisory_xact_lock(cost_budget_seed_key(org_id_of($1))))
			DELETE FROM cost_budgets WHERE org_id = org_id_of($1) AND id = $2 AND EXISTS (SELECT 1 FROM locked)`,
			scope.OrgID(), id)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return fmt.Errorf("delete organization cost budget: %w", err)
	}
	if deleted == 0 {
		return fmt.Errorf("delete organization cost budget: %w", ErrCostBudgetNotFound)
	}
	return nil
}

// SetOrgCostTimezone sets where the days and months of the organization's budgets begin.
func (q *Queries) SetOrgCostTimezone(ctx context.Context, scope OrgScope, timezone string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetOrgCostTimezone")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return fmt.Errorf("set organization timezone: %w", err)
	}
	tag, err := q.db.Exec(ctx, `UPDATE organizations SET timezone = $2 WHERE external_ref = $1`, scope.OrgID(), timezone)
	if err != nil {
		return fmt.Errorf("set organization timezone: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("set organization timezone: %w", ErrCostOrganizationNotFound)
	}
	return nil
}

// GetOrgCostTimezone returns where the days and months of the organization's budgets begin.
func (q *Queries) GetOrgCostTimezone(ctx context.Context, scope OrgScope) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOrgCostTimezone")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return "", fmt.Errorf("get organization timezone: %w", err)
	}
	var timezone string
	err := q.db.QueryRow(ctx, `SELECT timezone FROM organizations WHERE external_ref = $1`, scope.OrgID()).Scan(&timezone)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("get organization timezone: %w", ErrCostOrganizationNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("get organization timezone: %w", err)
	}
	return timezone, nil
}

// CostBudgetsForRun returns the job of one of the project's runs, "" when there is no such run,
// and every budget that applies to a run of that job, as CostBudgetsForJob does. It reads the
// run's job inside the statement that selects the budgets, so one round trip answers both.
func (q *Queries) CostBudgetsForRun(ctx context.Context, scope ProjectScope, runID string) (string, domain.CostBudgetSet, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CostBudgetsForRun")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return "", domain.CostBudgetSet{}, fmt.Errorf("cost budgets for run: %w", err)
	}
	batch := &pgx.Batch{}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	batch.Queue(`SELECT `+costBudgetColumns+` FROM cost_budgets b WHERE
		(b.project_id = $1 AND (b.scope_kind = 'project' OR (b.scope_kind = 'job' AND b.scope_id = (
			SELECT u.definition_id FROM runs u WHERE u.project_id = $1 AND u.id = NULLIF($2, '')::uuid))))
		OR b.org_id = (SELECT p.org_id FROM projects p WHERE p.id = $1)
		ORDER BY b.id`, projectID, runID)
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	batch.Queue(`
		SELECT COALESCE(p.org_id::text, ''), COALESCE(s.timezone, ''), COALESCE(o.timezone, ''),
		       COALESCE((SELECT u.definition_id::text FROM runs u WHERE u.project_id = $1 AND u.id = NULLIF($2, '')::uuid), ''),
		       statement_timestamp()
		FROM (SELECT $1::uuid AS id) me
		LEFT JOIN projects p ON p.id = me.id
		LEFT JOIN project_settings s ON s.project_id = me.id
		LEFT JOIN organizations o ON o.id = p.org_id`, projectID, runID)
	var (
		set   domain.CostBudgetSet
		jobID string
	)
	err = q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		rows, err := results.Query()
		if err != nil {
			return err
		}
		if set.Budgets, err = collectCostBudgets(rows); err != nil {
			return err
		}
		return results.QueryRow().Scan(&set.OrgKey, &set.ProjectTimezone, &set.OrgTimezone, &jobID, &set.Now)
	})
	if err != nil {
		return "", domain.CostBudgetSet{}, fmt.Errorf("cost budgets for run: %w", err)
	}
	return jobID, set, nil
}

// CostBudgetsForJob returns every budget that applies to a run of the job: the project's,
// the job's, and the organization's, with the timezones their periods follow.
func (q *Queries) CostBudgetsForJob(ctx context.Context, scope ProjectScope, jobID string) (domain.CostBudgetSet, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CostBudgetsForJob")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.CostBudgetSet{}, fmt.Errorf("cost budgets for job: %w", err)
	}
	var job *string
	if jobID != "" {
		job = &jobID
	}
	batch := &pgx.Batch{}
	batch.Queue(`SELECT `+costBudgetColumns+` FROM cost_budgets b WHERE
		(b.project_id = $1 AND (b.scope_kind = 'project' OR (b.scope_kind = 'job' AND b.scope_id = $2::uuid)))
		OR b.org_id = (SELECT p.org_id FROM projects p WHERE p.id = $1)
		ORDER BY b.id`, projectID, job)
	batch.Queue(`
		SELECT COALESCE(p.org_id::text, ''), COALESCE(s.timezone, ''), COALESCE(o.timezone, ''), statement_timestamp()
		FROM (SELECT $1::uuid AS id) me
		LEFT JOIN projects p ON p.id = me.id
		LEFT JOIN project_settings s ON s.project_id = me.id
		LEFT JOIN organizations o ON o.id = p.org_id`, projectID)
	var set domain.CostBudgetSet
	err = q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		rows, err := results.Query()
		if err != nil {
			return err
		}
		if set.Budgets, err = collectCostBudgets(rows); err != nil {
			return err
		}
		return results.QueryRow().Scan(&set.OrgKey, &set.ProjectTimezone, &set.OrgTimezone, &set.Now)
	})
	if err != nil {
		return domain.CostBudgetSet{}, fmt.Errorf("cost budgets for job: %w", err)
	}
	return set, nil
}
