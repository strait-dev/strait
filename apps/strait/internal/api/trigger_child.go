package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

// checkChildRunDepth stops runs from starting runs without end: a child sits one
// level below its parent and the chain has a fixed length.
func checkChildRunDepth(parent *domain.JobRun) error {
	if parent.LineageDepth >= domain.MaxJobChainDepth {
		return huma.Error400BadRequest(fmt.Sprintf("max lineage depth (%d) exceeded", domain.MaxJobChainDepth))
	}
	return nil
}

// childRun is a run that a running run asks for.
type childRun struct {
	parent *domain.JobRun
	job    *domain.Job
	run    *domain.JobRun
	// wait, when set, is the event the parent waits on for this child. The
	// parent's move to waiting, the child and the event commit together, so a
	// refused child leaves the parent as it was and a parent never waits on an
	// event that was not written.
	wait *domain.EventTrigger
	// failure is the message of an error that has no response of its own.
	failure string
}

// createChildRun creates a run on behalf of its parent. The child passes the
// same job check and admission as a trigger, and one parent holds at most
// domain.MaxRunChildren of them.
func (s *Server) createChildRun(ctx context.Context, child childRun) error {
	if err := runs.CheckJob(child.job); err != nil {
		return s.childRunAPIError(ctx, err, child.failure)
	}
	child.run.LineageDepth = child.parent.LineageDepth + 1

	quota, err := s.quotaCache.Get(ctx, child.job.ProjectID)
	if err != nil {
		return huma.Error500InternalServerError("failed to load project quota")
	}
	if err := s.checkTriggerDailyCostBudget(ctx, child.job.ProjectID, quota); err != nil {
		return err
	}
	parentScope, err := store.NewProjectScope(child.parent.ProjectID)
	if err != nil {
		return huma.Error404NotFound("run not found")
	}

	err = s.withTriggerLimitGuard(ctx, child.job, quota, func(guardCtx context.Context, guardTx store.DBTX) error {
		return s.withTriggerTx(guardCtx, guardTx, func(txCtx context.Context, tx store.DBTX) error {
			children, err := s.store.CountChildRunsForUpdate(txCtx, parentScope, child.parent.ID, domain.MaxRunChildren)
			if err != nil {
				return err
			}
			if children >= domain.MaxRunChildren {
				return triggerRefusal(http.StatusConflict, ErrorCodeConflict,
					fmt.Sprintf("run reached its limit of %d child runs", domain.MaxRunChildren), "child_limit")
			}
			if err := s.holdParentClaim(txCtx, tx, child.parent.ID); err != nil {
				return err
			}
			if child.wait != nil && child.parent.Status == domain.RunStateRunning {
				err := s.store.UpdateRunStatus(txCtx, child.parent.ID, domain.RunStateRunning, domain.RunStateWaiting, map[string]any{})
				if err != nil {
					return fmt.Errorf("move parent run to waiting: %w", err)
				}
			}
			if _, err := s.runTriggerer().Trigger(txCtx, runs.TriggerRequest{Run: child.run, Tx: tx}); err != nil {
				return err
			}
			if child.wait == nil {
				return nil
			}
			child.wait.EventKey = spawnAwaitEventKey(child.run.ID)
			if err := s.store.CreateEventTrigger(txCtx, child.wait); err != nil {
				return fmt.Errorf("create await event trigger: %w", err)
			}
			return nil
		})
	})
	return s.childRunAPIError(ctx, err, child.failure)
}

// spawnAwaitEventKey names the event a parent waits on for the child it spawned.
func spawnAwaitEventKey(childRunID string) string {
	return "spawn-await:" + childRunID
}

// holdParentClaim keeps the parent claimed by the token's attempt until tx
// ends, so a holder the run has moved past creates nothing. It runs before any
// write to the parent: it takes the project row before the run row, the order a
// project delete takes them in.
func (s *Server) holdParentClaim(ctx context.Context, tx store.DBTX, parentRunID string) error {
	if tx == nil {
		return s.ensureSDKRunActive(ctx, parentRunID)
	}
	return store.New(tx).HoldRunClaim(ctx, parentRunID, runTokenAttemptFromContext(ctx))
}

func (s *Server) childRunAPIError(ctx context.Context, err error, failure string) error {
	if err == nil {
		return nil
	}
	if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
		return sdkErr
	}
	if errors.Is(err, domain.ErrIdempotencyConflict) {
		return huma.Error409Conflict("idempotency key conflict: a run with this key is already active")
	}
	if apiErr := enqueueAPIError(err); apiErr != nil {
		return apiErr
	}
	if apiErr := triggerRunsAPIError(err); apiErr != nil {
		return apiErr
	}
	return s.triggerLimitAPIError(err, failure)
}
