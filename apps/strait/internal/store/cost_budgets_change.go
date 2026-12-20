package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// CostBudgetChange is a change to a cost budget. A nil field stays.
type CostBudgetChange struct {
	LimitMicroUSD *int64
	OnBreach      *domain.CostBudgetAction
}

// CreateCostBudget creates a project, job or agent budget. The scope has one budget for a period, so a second
// one is ErrCostBudgetExists. A job budget needs a job of the project.
func (q *Queries) CreateCostBudget(ctx context.Context, scope ProjectScope, budget domain.CostBudget) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateCostBudget")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("create cost budget: %w", err)
	}
	var saved domain.CostBudget
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if err := q.requireWritableProject(ctx, projectID); err != nil {
			return err
		}
		if budget.Scope == domain.CostBudgetJob {
			if err := q.getBudgetJob(ctx, projectID, budget.ScopeID); err != nil {
				return err
			}
		}
		var err error
		saved, err = scanCostBudget(q.db.QueryRow(ctx, `
			INSERT INTO cost_budgets AS b (project_id, scope_kind, scope_id, period, limit_microusd, on_breach)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT ON CONSTRAINT cost_budgets_owner_period_key DO NOTHING
			RETURNING `+costBudgetColumns,
			projectID, string(budget.Scope), nilIfEmptyString(budget.ScopeID), string(budget.Period), budget.LimitMicroUSD, string(budget.OnBreach)))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrCostBudgetExists
		}
		if err != nil {
			return err
		}
		return q.touchProjectSettings(ctx, projectID)
	})
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("create cost budget: %w", err)
	}
	return saved, nil
}

// getBudgetJob returns ErrJobNotFound when the project has no such job.
func (q *Queries) getBudgetJob(ctx context.Context, projectID, jobID string) error {
	var known bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE project_id = $1 AND id = $2)`, projectID, jobID).Scan(&known); err != nil {
		return fmt.Errorf("read the job: %w", err)
	}
	if !known {
		return ErrJobNotFound
	}
	return nil
}

// GetCostBudget returns one of the project's own budgets.
func (q *Queries) GetCostBudget(ctx context.Context, scope ProjectScope, id string) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostBudget")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("get cost budget: %w", err)
	}
	budget, err := scanCostBudget(q.db.QueryRow(ctx,
		`SELECT `+costBudgetColumns+` FROM cost_budgets b WHERE b.project_id = $1 AND b.id = $2 AND `+liveProject("$1"), projectID, id))
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("get cost budget: %w", costBudgetError(err))
	}
	return budget, nil
}

// UpdateCostBudget changes the limit and the action of one of the project's budgets.
func (q *Queries) UpdateCostBudget(ctx context.Context, scope ProjectScope, id string, change CostBudgetChange) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateCostBudget")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("update cost budget: %w", err)
	}
	var saved domain.CostBudget
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if err := q.requireWritableProject(ctx, projectID); err != nil {
			return err
		}
		var err error
		saved, err = scanCostBudget(q.db.QueryRow(ctx, `
			UPDATE cost_budgets b SET limit_microusd = COALESCE($3, b.limit_microusd), on_breach = COALESCE($4, b.on_breach), updated_at = now()
			WHERE b.project_id = $1 AND b.id = $2
			RETURNING `+costBudgetColumns, projectID, id, change.LimitMicroUSD, (*string)(change.OnBreach)))
		if err != nil {
			return costBudgetError(err)
		}
		return q.touchProjectSettings(ctx, projectID)
	})
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("update cost budget: %w", err)
	}
	return saved, nil
}

// CreateOrgCostBudget creates a budget of the organization. It has one for a period, so a second one is
// ErrCostBudgetExists.
func (q *Queries) CreateOrgCostBudget(ctx context.Context, scope OrgScope, budget domain.CostBudget) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateOrgCostBudget")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return domain.CostBudget{}, fmt.Errorf("create organization cost budget: %w", err)
	}
	saved, err := q.writeOrgCostBudget(ctx, `
		INSERT INTO cost_budgets AS b (org_id, scope_kind, period, limit_microusd, on_breach)
		SELECT o.id, 'organization', $2, $3, $4 FROM organizations o WHERE o.external_ref = $1
		ON CONFLICT ON CONSTRAINT cost_budgets_owner_period_key DO NOTHING
		RETURNING `+costBudgetColumns,
		scope.OrgID(), string(budget.Period), budget.LimitMicroUSD, string(budget.OnBreach))
	if errors.Is(err, pgx.ErrNoRows) {
		// No row means the budget exists, or the organization does not.
		if _, err := q.GetOrgCostTimezone(ctx, scope); err != nil {
			return domain.CostBudget{}, fmt.Errorf("create organization cost budget: %w", err)
		}
		return domain.CostBudget{}, fmt.Errorf("create organization cost budget: %w", ErrCostBudgetExists)
	}
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("create organization cost budget: %w", err)
	}
	return saved, nil
}

// GetOrgCostBudget returns one of the organization's own budgets.
func (q *Queries) GetOrgCostBudget(ctx context.Context, scope OrgScope, id string) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOrgCostBudget")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return domain.CostBudget{}, fmt.Errorf("get organization cost budget: %w", err)
	}
	budget, err := scanCostBudget(q.db.QueryRow(ctx,
		`SELECT `+costBudgetColumns+` FROM cost_budgets b WHERE b.org_id = org_id_of($1) AND b.id = $2`, scope.OrgID(), id))
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("get organization cost budget: %w", costBudgetError(err))
	}
	return budget, nil
}

// UpdateOrgCostBudget changes the limit and the action of one of the organization's budgets.
func (q *Queries) UpdateOrgCostBudget(ctx context.Context, scope OrgScope, id string, change CostBudgetChange) (domain.CostBudget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateOrgCostBudget")
	defer span.End()

	if _, err := bindOrgScope(scope); err != nil {
		return domain.CostBudget{}, fmt.Errorf("update organization cost budget: %w", err)
	}
	saved, err := q.writeOrgCostBudget(ctx, `
		UPDATE cost_budgets b SET limit_microusd = COALESCE($3, b.limit_microusd), on_breach = COALESCE($4, b.on_breach), updated_at = now()
		WHERE b.org_id = org_id_of($1) AND b.id = $2
		RETURNING `+costBudgetColumns, scope.OrgID(), id, change.LimitMicroUSD, (*string)(change.OnBreach))
	if err != nil {
		return domain.CostBudget{}, fmt.Errorf("update organization cost budget: %w", costBudgetError(err))
	}
	return saved, nil
}

// writeOrgCostBudget runs a statement that writes one budget of the organization and returns it. The row belongs to no
// project, so a caller held to one may read it and not write it. The statement filters to the organization.
func (q *Queries) writeOrgCostBudget(ctx context.Context, sql string, args ...any) (domain.CostBudget, error) {
	var saved domain.CostBudget
	err := q.acrossOrganization(ctx, func(ctx context.Context, q *Queries) error {
		var err error
		saved, err = scanCostBudget(q.db.QueryRow(ctx, sql, args...))
		return err
	})
	return saved, err
}

// costBudgetError names the row that is not there.
func costBudgetError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrCostBudgetNotFound
	}
	return err
}
