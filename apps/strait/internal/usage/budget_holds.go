package usage

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"
)

// Who released a hold that no person approved.
const (
	budgetReleasedByRoom     = "budget_room"
	budgetReleasedByRunMoved = "run_moved"
)

const (
	budgetHoldBatch     = 100
	budgetHoldListLimit = 500
)

// ListHolds returns the project's runs that budgets hold, oldest first.
func (b *Budgets) ListHolds(ctx context.Context, scope store.ProjectScope) ([]domain.CostHold, error) {
	return b.data.ListCostHolds(ctx, scope, budgetHoldListLimit)
}

// BudgetApprover is who approves a held run and which budgets they may pass.
type BudgetApprover struct {
	// ID is recorded as who released the hold.
	ID string
	// Project covers the budgets of the project and its jobs, Organization the
	// budgets of its organization.
	Project      bool
	Organization bool
}

// Approve lets a held run pass the budgets that hold it and queues it again. Budgets that
// block still apply at its next claim. The approver must cover every budget holding the
// run, and one who does not cover the project's acts only on a run the organization holds.
func (b *Budgets) Approve(ctx context.Context, scope store.ProjectScope, runID string, approver BudgetApprover) error {
	hold, err := b.data.GetCostHold(ctx, scope, runID)
	if err != nil {
		return err
	}
	set, err := b.data.CostBudgetsForJob(ctx, scope, hold.JobID)
	if err != nil {
		return fmt.Errorf("approve budget hold: %w", err)
	}
	estimate := b.estimate(ctx, hold.JobID)
	return b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		if err := tx.LockCostBudgets(ctx, scope, orgLockKey(set)); err != nil {
			return err
		}
		current, err := tx.GetCostHold(ctx, scope, runID)
		if err != nil {
			return err
		}
		if current.RunState != domain.RunStatePaused {
			return ErrBudgetHoldNotPaused
		}
		approved, err := approver.passes(set.Budgets, current.BudgetIDs)
		if err != nil {
			return err
		}
		return b.release(ctx, tx, scope, current, approver.ID, approved, estimate)
	})
}

// passes returns which of the held budget ids the approver's approval covers.
func (a BudgetApprover) passes(budgets []domain.CostBudget, held []string) ([]string, error) {
	approved := slices.Clone(held)
	organizationHolds := false
	for _, budget := range budgets {
		if !slices.Contains(approved, budget.ID) {
			continue
		}
		organization := budget.Scope == domain.CostBudgetOrganization
		holds := budget.OnBreach == domain.CostBudgetHold
		organizationHolds = organizationHolds || (organization && holds)
		if (organization && a.Organization) || (!organization && a.Project) {
			continue
		}
		if holds {
			return nil, ErrBudgetApprovalForbidden
		}
		// A budget that only warned is not approved either: it must still stop the
		// run if it holds by the next claim.
		approved = slices.DeleteFunc(approved, func(id string) bool { return id == budget.ID })
	}
	if !a.Project && !organizationHolds {
		return nil, ErrBudgetApprovalForbidden
	}
	return approved, nil
}

// release closes the open hold, queues the run, and reserves for its next claim. A hold
// another caller already closed changes nothing.
func (b *Budgets) release(ctx context.Context, tx BudgetTx, scope store.ProjectScope, hold domain.CostHold,
	releasedBy string, approved []string, estimate runEstimate,
) error {
	closed, err := tx.CloseCostHold(ctx, scope, hold.RunID, releasedBy, approved)
	if err != nil || !closed {
		return err
	}
	if err := tx.UpdateRunStatus(store.WithRunClaim(ctx, hold.RunID, hold.RunGeneration),
		hold.RunID, domain.RunStatePaused, domain.RunStateQueued, map[string]any{
			"started_at": nil, "finished_at": nil,
		}); err != nil {
		return err
	}
	return tx.ReserveRunCost(ctx, scope, domain.CostReservation{
		RunID: hold.RunID, JobID: hold.JobID,
		ClaimGeneration: hold.RunGeneration + 1, AmountMicroUSD: estimate.reservation(),
	}, runChargeKey(hold.RunID))
}

// ReleaseHeld queues every held run whose budgets have room again, because a limit was
// raised, a budget removed, or a new period began. It also closes the holds of runs that
// were moved by other means and drops reservations that no longer count. Several nodes may
// run it at once: a hold is released once. It returns how many runs it queued.
func (b *Budgets) ReleaseHeld(ctx context.Context) (int, error) {
	if b == nil {
		return 0, nil
	}
	system := store.NewSystemScope("cost-holds")
	var errs []error
	if _, err := b.data.DeleteStaleCostReservations(ctx, system, BudgetCostGrace); err != nil {
		errs = append(errs, err)
	}
	released, after := 0, ""
	for ctx.Err() == nil {
		holds, err := b.data.ListOpenCostHolds(ctx, system, after, budgetHoldBatch)
		if err != nil {
			errs = append(errs, err)
			break
		}
		for _, hold := range holds {
			queued, err := b.releaseWithRoom(ctx, hold)
			if err != nil {
				errs = append(errs, fmt.Errorf("release held run %s: %w", hold.RunID, err))
				continue
			}
			if queued {
				released++
			}
		}
		if len(holds) < budgetHoldBatch {
			break
		}
		after = holds[len(holds)-1].RunID
	}
	return released, errors.Join(errs...)
}

func (b *Budgets) releaseWithRoom(ctx context.Context, listed domain.CostHold) (bool, error) {
	scope, err := store.NewProjectScope(listed.ProjectID)
	if err != nil {
		return false, err
	}
	set, err := b.data.CostBudgetsForJob(ctx, scope, listed.JobID)
	if err != nil {
		return false, err
	}
	estimate := b.estimate(ctx, listed.JobID)
	queued := false
	err = b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		queued = false
		if err := tx.LockCostBudgets(ctx, scope, orgLockKey(set)); err != nil {
			return err
		}
		// Read again under the lock: a claim may have held the run anew since the list.
		hold, err := tx.GetCostHold(ctx, scope, listed.RunID)
		if errors.Is(err, store.ErrCostHoldNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if hold.RunState != domain.RunStatePaused {
			_, err := tx.CloseCostHold(ctx, scope, hold.RunID, budgetReleasedByRunMoved, nil)
			return err
		}
		claim := RunClaim{ProjectID: hold.ProjectID, JobID: hold.JobID, RunID: hold.RunID}
		decision, err := b.decide(ctx, tx, scope, set, claim, estimate, hold.ApprovedBudgetIDs)
		if err != nil {
			return err
		}
		if action := decision.action(); action == domain.CostBudgetBlock || action == domain.CostBudgetHold {
			return nil
		}
		queued = true
		return b.release(ctx, tx, scope, hold, budgetReleasedByRoom, nil, estimate)
	})
	if errors.Is(err, store.ErrRunConflict) {
		return false, nil
	}
	return queued && err == nil, err
}

// recordRunPrice records a run's own cost, settles its reservation, and announces the
// budgets that cost used up, in one transaction.
func (b *Budgets) recordRunPrice(ctx context.Context, projectID string, charge domain.CostCharge) (bool, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return false, err
	}
	var recorded bool
	err = b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		// The job is read from the ledger row's run, so the budgets are selected by it.
		jobID, err := tx.RunJobID(ctx, scope, charge.RunID)
		if err != nil {
			return err
		}
		set, err := tx.CostBudgetsForJob(ctx, scope, jobID)
		if err != nil {
			return err
		}
		if len(set.Budgets) > 0 {
			if err := tx.LockCostBudgets(ctx, scope, orgLockKey(set)); err != nil {
				return err
			}
		}
		recorded, err = tx.SettleCost(ctx, scope, charge)
		if err != nil || !recorded {
			return err
		}
		used, err := b.usedUp(ctx, tx, scope, set, RunClaim{ProjectID: projectID, JobID: jobID, RunID: charge.RunID})
		if err != nil {
			return err
		}
		return b.announce(ctx, tx, scope, charge.RunID, used)
	})
	return recorded, err
}

// usedUp returns the budgets that recorded spend has used up. A day or month budget is
// used up when spend reaches its limit; a per-run budget when the run's spend passes it,
// because a run may spend all of it.
func (b *Budgets) usedUp(ctx context.Context, tx BudgetTx, scope store.ProjectScope, set domain.CostBudgetSet,
	claim RunClaim,
) ([]budgetBreach, error) {
	var used []budgetBreach
	for _, budget := range set.Budgets {
		query, window, err := b.useQuery(budget, set, claim)
		if err != nil {
			return nil, err
		}
		use, err := tx.SumCostUse(ctx, scope, query, BudgetCostGrace)
		if err != nil {
			return nil, err
		}
		over := use.SpentMicroUSD >= budget.LimitMicroUSD
		if budget.Period == domain.CostPeriodRun {
			over = use.SpentMicroUSD > budget.LimitMicroUSD
		}
		if over {
			used = append(used, budgetBreach{budget: budget, use: use, periodKey: breachPeriodKey(window, budget)})
		}
	}
	return used, nil
}
