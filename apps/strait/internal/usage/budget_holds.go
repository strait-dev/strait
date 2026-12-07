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

// Approve lets a held run pass the budgets that hold it and queues it again. Budgets that
// block still apply at its next claim. mayApproveOrganization must be set to pass an
// organization budget.
func (b *Budgets) Approve(ctx context.Context, scope store.ProjectScope, runID, approver string, mayApproveOrganization bool) error {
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
		approved := slices.Clone(current.BudgetIDs)
		if !mayApproveOrganization {
			for _, budget := range set.Budgets {
				if budget.Scope != domain.CostBudgetOrganization || !slices.Contains(approved, budget.ID) {
					continue
				}
				if budget.OnBreach == domain.CostBudgetHold {
					return ErrBudgetApprovalForbidden
				}
				// An organization budget that only warned is not approved either: it
				// must still stop the run if it holds by the next claim.
				approved = slices.DeleteFunc(approved, func(id string) bool { return id == budget.ID })
			}
		}
		return b.release(ctx, tx, scope, current, approver, approved, estimate)
	})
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

// RunCharge is a cost a run reports while it is running.
type RunCharge struct {
	// Key makes reporting the same cost again do nothing.
	Key            string
	ExecutionMode  string
	AmountMicroUSD int64
}

// ChargeRun records a cost a running run reports and applies its per-run budgets to what
// the run has spent so far. A block budget it has passed ends the run as non-retryable and
// returns ErrBudgetExhausted; a hold budget pauses it and returns ErrBudgetHeld; a warn
// budget only announces the breach. What the run already did stays done and recorded.
func (b *Budgets) ChargeRun(ctx context.Context, claim RunClaim, charge RunCharge) error {
	if charge.AmountMicroUSD < 0 {
		return NewBudgetInvalid("a run cost must not be negative")
	}
	scope, err := store.NewProjectScope(claim.ProjectID)
	if err != nil {
		return degraded("scope budgets", err)
	}
	set, err := b.data.CostBudgetsForJob(ctx, scope, claim.JobID)
	if err != nil {
		return degraded("read budgets", err)
	}
	var decision budgetDecision
	err = b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		decision = budgetDecision{}
		if len(set.Budgets) > 0 {
			if err := tx.LockCostBudgets(ctx, scope, orgLockKey(set)); err != nil {
				return err
			}
		}
		recorded, err := tx.SettleCost(ctx, scope, domain.CostCharge{
			Key: charge.Key, RunID: claim.RunID, ExecutionMode: charge.ExecutionMode,
			AmountMicroUSD: charge.AmountMicroUSD, At: b.now(), KeepReservation: true,
		})
		if err != nil || !recorded {
			return err
		}
		approved, err := tx.ApprovedCostBudgets(ctx, scope, claim.RunID)
		if err != nil {
			return err
		}
		for _, budget := range set.Budgets {
			if budget.Period != domain.CostPeriodRun ||
				(budget.OnBreach != domain.CostBudgetBlock && slices.Contains(approved, budget.ID)) {
				continue
			}
			use, err := tx.SumCostUse(ctx, scope, domain.CostUseQuery{RunID: claim.RunID}, BudgetCostGrace)
			if err != nil {
				return err
			}
			if use.SpentMicroUSD > budget.LimitMicroUSD {
				decision.breaches = append(decision.breaches, budgetBreach{
					budget: budget, use: use,
					periodKey: breachPeriodKey(costWindow{Key: claim.RunID}, budget),
				})
			}
		}
		if err := b.announce(ctx, tx, scope, claim.RunID, decision.breaches); err != nil {
			return err
		}
		return b.stopRunning(ctx, tx, scope, claim, decision)
	})
	if err != nil {
		return fmt.Errorf("charge run %s: %w", claim.RunID, err)
	}
	if action := decision.action(); action == domain.CostBudgetBlock || action == domain.CostBudgetHold {
		return decision.err()
	}
	return nil
}

func (b *Budgets) stopRunning(ctx context.Context, tx BudgetTx, scope store.ProjectScope, claim RunClaim, decision budgetDecision) error {
	switch decision.action() {
	case domain.CostBudgetBlock:
		return tx.UpdateRunStatus(store.WithRunClaim(ctx, claim.RunID, claim.Generation),
			claim.RunID, domain.RunStateRunning, domain.RunStateDeadLetter, map[string]any{
				"error":          decision.err().Error(),
				"failure_reason": domain.FailureReasonNonRetryable,
			})
	case domain.CostBudgetHold:
		return b.hold(ctx, tx, scope, claim, decision)
	default:
		return nil
	}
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
		claim := RunClaim{ProjectID: projectID, JobID: jobID, RunID: charge.RunID}
		var used []budgetBreach
		for _, budget := range set.Budgets {
			query, window, err := b.useQuery(budget, set, claim)
			if err != nil {
				return err
			}
			use, err := tx.SumCostUse(ctx, scope, query, BudgetCostGrace)
			if err != nil {
				return err
			}
			over := use.SpentMicroUSD >= budget.LimitMicroUSD
			if budget.Period == domain.CostPeriodRun {
				over = use.SpentMicroUSD > budget.LimitMicroUSD
			}
			if over {
				used = append(used, budgetBreach{budget: budget, use: use, periodKey: breachPeriodKey(window, budget)})
			}
		}
		return b.announce(ctx, tx, scope, charge.RunID, used)
	})
	return recorded, err
}
