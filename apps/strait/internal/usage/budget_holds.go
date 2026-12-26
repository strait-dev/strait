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
// A run of a paused pipeline run passes them too, and the resume of the pipeline run queues it.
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
		pipelinePaused, err := lockHeldRun(ctx, tx, scope, runID)
		if err != nil {
			return err
		}
		current, err := tx.GetCostHold(ctx, scope, runID)
		if err != nil {
			return err
		}
		if !current.Holds() {
			return ErrBudgetHoldNotPaused
		}
		approved, err := approver.passes(set.Budgets, current.BudgetIDs)
		if err != nil {
			return err
		}
		if pipelinePaused {
			_, err := tx.CloseCostHold(ctx, scope, current.RunID, approver.ID, approved)
			return err
		}
		queued, err := requeue(ctx, tx, scope, current, approver.ID, approved)
		if err != nil || !queued {
			return err
		}
		return tx.ReserveRunCost(ctx, scope, nextClaim(current, estimate), runChargeKey(current.RunID))
	})
}

// passes returns which of the held budget ids the approver's approval covers.
func (a BudgetApprover) passes(budgets []domain.CostBudget, held []string) ([]string, error) {
	approved := slices.Clone(held)
	organizationHolds := false
	for i := range budgets {
		budget := &budgets[i]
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

// lockHeldRun takes the pipeline run of the held run, then its cost locks, and all of them before
// its hold, the order every path that moves a held run follows. It reports whether that pipeline run
// is paused: nothing but its resume may then queue the run (specs/pipelinepause).
func lockHeldRun(ctx context.Context, tx BudgetTx, scope store.ProjectScope, runID string) (pipelinePaused bool, err error) {
	if pipelinePaused, err = tx.LockPipelineOfRun(ctx, scope, runID); err != nil {
		return false, err
	}
	_, err = tx.LockRunForCost(ctx, scope, runID)
	if errors.Is(err, store.ErrRunNotFound) {
		return false, fmt.Errorf("%w: run %s is gone", store.ErrCostHoldNotFound, runID)
	}
	return pipelinePaused, err
}

// requeue closes the open hold and queues the run. It reports false, and changes nothing,
// when another caller already closed the hold.
func requeue(ctx context.Context, tx BudgetTx, scope store.ProjectScope, hold domain.CostHold,
	releasedBy string, approved []string,
) (bool, error) {
	closed, err := tx.CloseCostHold(ctx, scope, hold.RunID, releasedBy, approved)
	if err != nil || !closed {
		return false, err
	}
	err = tx.UpdateRunStatus(store.WithRunClaim(ctx, hold.RunID, hold.RunGeneration),
		hold.RunID, domain.RunStatePaused, domain.RunStateQueued, map[string]any{
			"started_at": nil, "finished_at": nil,
		})
	if err == nil && hold.WorkflowID != "" {
		// A workflow run gets its ready event with the move, as one a registration releases does.
		err = tx.AnnounceQueuedWorkflowRun(ctx, scope, hold.RunID)
	}
	return err == nil, err
}

// nextClaim is what a released run reserves for the claim that will follow.
func nextClaim(hold domain.CostHold, estimate runEstimate) domain.CostReservation {
	return domain.CostReservation{
		RunID: hold.RunID, JobID: hold.JobID, WorkflowID: hold.WorkflowID,
		ClaimGeneration: hold.RunGeneration + 1, AmountMicroUSD: estimate.reservation(),
	}
}

// ReleaseHeld queues every held run whose budgets have room again, because a limit was
// raised, a budget removed, or a new period began. It also closes the holds of runs that
// were moved by other means and leaves those runs as they are, even one that is paused again.
// A held run of a paused pipeline run stays held until a pass after the resume.
// It drops reservations that no longer count. Several nodes may run it at once: a hold is
// released once. It returns how many runs it queued.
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
		for i := range holds {
			hold := &holds[i]
			queued, err := b.releaseWithRoom(ctx, *hold)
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

// errNoBudgetRoom rolls back the release of a run whose budgets still have no room.
var errNoBudgetRoom = errors.New("budget still has no room")

func (b *Budgets) releaseWithRoom(ctx context.Context, listed domain.CostHold) (bool, error) {
	scope, err := store.NewProjectScope(listed.ProjectID)
	if err != nil {
		return false, err
	}
	set, err := b.data.CostBudgetsForJob(ctx, scope, listed.JobID)
	if err != nil {
		return false, err
	}
	applied, err := b.apply(set, listed.RunID)
	if err != nil {
		return false, err
	}
	estimate := b.estimate(ctx, listed.JobID)
	queued := false
	err = b.seeded(ctx, scope, applied, func() error {
		return b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
			var err error
			queued, err = b.releaseHeldRun(ctx, tx, scope, listed.RunID, applied, estimate)
			return err
		})
	})
	if errors.Is(err, store.ErrRunConflict) || errors.Is(err, errNoBudgetRoom) || errors.Is(err, store.ErrCostHoldNotFound) {
		return false, nil
	}
	return queued && err == nil, err
}

// releaseHeldRun queues the held run and reserves for its next claim only if its budgets
// have room; errNoBudgetRoom undoes the rest.
func (b *Budgets) releaseHeldRun(ctx context.Context, tx BudgetTx, scope store.ProjectScope, runID string,
	applied []appliedBudget, estimate runEstimate,
) (bool, error) {
	pipelinePaused, err := lockHeldRun(ctx, tx, scope, runID)
	if err != nil {
		return false, err
	}
	// Read again under the lock: a claim may have held the run anew since the list.
	hold, err := tx.GetCostHold(ctx, scope, runID)
	if err != nil {
		return false, err
	}
	if !hold.Holds() {
		_, err := tx.CloseCostHold(ctx, scope, hold.RunID, budgetReleasedByRunMoved, nil)
		return false, err
	}
	if pipelinePaused {
		return false, nil
	}
	queued, err := requeue(ctx, tx, scope, hold, budgetReleasedByRoom, nil)
	if err != nil || !queued {
		return false, err
	}
	admission := domain.CostAdmission{
		Reservation:      nextClaim(hold, estimate),
		ChargeKey:        runChargeKey(hold.RunID),
		EstimateMicroUSD: estimate.average,
		Budgets:          windowsOf(applied),
	}
	check, err := tx.ReserveCostBudgets(ctx, scope, admission)
	if err != nil {
		return false, err
	}
	if check.Unseeded {
		return false, errCounterUnseeded
	}
	if check.Reserved {
		return true, nil
	}
	switch judge(applied, check.Budgets, estimate).action() {
	case domain.CostBudgetBlock, domain.CostBudgetHold:
		return false, errNoBudgetRoom
	default:
		return true, tx.ReserveRunCost(ctx, scope, admission.Reservation, admission.ChargeKey)
	}
}

// recordRunPrice records a run's own cost, settles its reservation, and announces the
// budgets that cost used up, in one transaction. The run's job and budgets are read in one
// round trip, and the charge is settled in one more that also reads the counters it added
// to, so a budgeted cost takes two round trips between the begin and the commit.
func (b *Budgets) recordRunPrice(ctx context.Context, projectID string, charge domain.CostCharge) (bool, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return false, err
	}
	var recorded bool
	data := b.data //nolint:nilaway // NewBudgets is nil only for nil data, and callers pass a store
	err = data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		// The job is read from the ledger row's run, so the budgets are selected by it.
		jobID, set, err := tx.CostBudgetsForRun(ctx, scope, charge.RunID)
		if err != nil {
			return err
		}
		applied, err := b.apply(set, charge.RunID)
		if err != nil {
			return err
		}
		var counters map[string]domain.CostUse
		// The cost is dated where its window was picked.
		if !set.Now.IsZero() {
			charge.At = set.Now
		}
		recorded, counters, err = tx.SettleCostCounted(ctx, scope, charge, windowsOf(applied))
		if err != nil || !recorded {
			return err
		}
		used, err := b.usedUpBy(ctx, tx, scope, applied, counters,
			RunClaim{ProjectID: projectID, JobID: jobID, RunID: charge.RunID})
		if err != nil {
			return err
		}
		return b.announce(ctx, tx, scope, charge.RunID, used)
	})
	return recorded, err
}

// usedUp returns the budgets that recorded spend has used up. A day or month budget is
// used up when spend reaches its limit; a per-run budget when the run's spend passes it,
// because a run may spend all of it. Spend comes from the counters, which this transaction
// has already added to; a budget without a counter for its window is summed from the ledger.
func (b *Budgets) usedUp(ctx context.Context, tx BudgetTx, scope store.ProjectScope, set domain.CostBudgetSet,
	claim RunClaim,
) ([]budgetBreach, error) {
	if len(set.Budgets) == 0 {
		return nil, nil
	}
	applied, err := b.apply(set, claim.RunID)
	if err != nil {
		return nil, err
	}
	counters, err := tx.ReadCostBudgetCounters(ctx, scope, windowsOf(applied))
	if err != nil {
		return nil, err
	}
	return b.usedUpBy(ctx, tx, scope, applied, counters, claim)
}

// usedUpBy is usedUp for counters that are already read.
func (b *Budgets) usedUpBy(ctx context.Context, tx BudgetTx, scope store.ProjectScope, applied []appliedBudget,
	counters map[string]domain.CostUse, claim RunClaim,
) ([]budgetBreach, error) {
	var used []budgetBreach
	for i := range applied {
		a := &applied[i]
		budget := a.Budget
		use, ok := counters[budget.ID]
		if !ok {
			var err error
			query := domain.CostUseQuery{Organization: budget.Scope == domain.CostBudgetOrganization, From: a.From, To: a.To}
			if budget.Period == domain.CostPeriodRun {
				query.RunID = claim.RunID
			} else if budget.Scope == domain.CostBudgetJob {
				query.JobID = claim.JobID
			}
			if use, err = tx.SumCostUse(ctx, scope, query, BudgetCostGrace); err != nil {
				return nil, err
			}
		}
		over := use.SpentMicroUSD >= budget.LimitMicroUSD
		if budget.Period == domain.CostPeriodRun {
			over = use.SpentMicroUSD > budget.LimitMicroUSD
		}
		if over {
			used = append(used, budgetBreach{budget: budget, use: use, periodKey: breachPeriodKey(a.key, budget)})
		}
	}
	return used, nil
}
