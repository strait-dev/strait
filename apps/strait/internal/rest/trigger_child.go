package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// childRun is a run that a running run asks for.
type childRun struct {
	parent *domain.JobRun
	job    *domain.Job
	run    *domain.JobRun
	// wait, when set, is the event the parent waits on for this child. The
	// parent's move to waiting, the child, the event and the mark that the end of
	// the last child resumes the parent commit together, so a refused child
	// leaves the parent as it was and a parent never waits on an event that was
	// not written. A project with no room for another wait gets no child either.
	wait *domain.EventTrigger
	// payloadRef, when set, is a value of the parent that the child gets a copy of as its payload.
	payloadRef *domain.ValueRef
	// payloadInherited is a payload the child takes over from its parent. It was held to the job's schema when
	// the parent was created, and a schema that changed since does not stop a run from continuing.
	payloadInherited bool
	// failure is the message of an error that has no response of its own.
	failure string
}

// createChildRun creates a run on behalf of its parent. The child stays in the
// parent's environment, passes the same job check and admission as a trigger. The settings of the parent's project
// bound how many runs one run starts and how deep a chain goes, so that runs
// cannot start runs without end.
func (s *Server) createChildRun(ctx context.Context, child childRun) error {
	parentScope, err := store.NewProjectScope(child.parent.ProjectID)
	if err != nil {
		return huma.Error404NotFound("run not found")
	}
	// First, so that nothing about a job in another environment is answered.
	if err := s.requireChildEnvironment(ctx, parentScope, child); err != nil {
		return err
	}
	if err := s.requireNewRunAllowed(ctx, child.job.ProjectID, child.job); err != nil {
		return err
	}
	if err := runs.CheckJob(child.job); err != nil {
		return s.childRunAPIError(ctx, err, child.failure)
	}
	if err := s.checkChildPayload(ctx, child); err != nil {
		return err
	}
	maxChildren, quota, err := s.admitChildLineage(ctx, child)
	if err != nil {
		return err
	}

	if err := s.copyPayload(ctx, child); err != nil {
		return err
	}

	err = s.withTriggerLimitGuard(ctx, child.job, quota, func(guardCtx context.Context, guardTx store.DBTX) error {
		return s.inSavepoint(guardCtx, guardTx, func(txCtx context.Context, tx store.DBTX) error {
			return s.insertChildRun(txCtx, tx, parentScope, child, maxChildren)
		})
	})
	return s.childRunAPIError(ctx, err, child.failure)
}

// checkChildPayload holds the payload a child is sent to the schema of its job, as a trigger is.
func (s *Server) checkChildPayload(ctx context.Context, child childRun) error {
	if child.payloadInherited || len(child.job.PayloadSchema) == 0 {
		return nil
	}
	payload := child.run.Payload
	if child.payloadRef != nil {
		data, err := s.values.Load(ctx, store.RunValueOwner(child.parent.ProjectID, child.parent.ID), *child.payloadRef)
		if err != nil {
			return valueAPIError(err, "failed to read payload")
		}
		if payload, err = valueDocument(data); err != nil {
			return err
		}
	}
	if err := validatePayloadAgainstSchema(payload, child.job.PayloadSchema); err != nil {
		return huma.Error400BadRequest("payload validation failed: " + err.Error())
	}
	return nil
}

// admitChildLineage holds the child to the parent project's depth limit and the
// child project's daily budget. It returns how many children the parent may
// have and the quota the child is admitted under.
func (s *Server) admitChildLineage(ctx context.Context, child childRun) (int, *store.ProjectQuota, error) {
	parentQuota, err := s.quotaCache.Get(ctx, child.parent.ProjectID)
	if err != nil {
		return 0, nil, internalError("failed to load project quota", err)
	}
	maxChildren, maxDepth := parentQuota.RunLineageLimits()
	if child.parent.LineageDepth >= maxDepth {
		return 0, nil, triggerRefusal(http.StatusBadRequest, ErrorCodeBadRequest,
			fmt.Sprintf("max lineage depth (%d) exceeded", maxDepth), "depth_limit")
	}
	child.run.LineageDepth = child.parent.LineageDepth + 1

	quota := parentQuota
	if child.job.ProjectID != child.parent.ProjectID {
		if quota, err = s.quotaCache.Get(ctx, child.job.ProjectID); err != nil {
			return 0, nil, internalError("failed to load project quota", err)
		}
	}
	if err := s.checkTriggerDailyCostBudget(ctx, child.job.ProjectID, quota); err != nil {
		return 0, nil, err
	}
	return maxChildren, quota, nil
}

// insertChildRun writes the child, and what waits for it, in one transaction.
func (s *Server) insertChildRun(txCtx context.Context, tx store.DBTX, parentScope store.ProjectScope, child childRun, maxChildren int) error {
	children, err := s.runIntakeStore().CountChildRunsForUpdate(txCtx, parentScope, child.parent.ID)
	if err != nil {
		return err
	}
	if children >= maxChildren {
		return triggerRefusal(http.StatusConflict, ErrorCodeConflict,
			fmt.Sprintf("run reached its limit of %d child runs", maxChildren), "child_limit")
	}
	if err := s.holdParentClaim(txCtx, tx, child.parent.ID); err != nil {
		return err
	}
	if child.wait != nil && child.parent.Status == domain.RunStateRunning {
		err := s.runStore().UpdateRunStatusScoped(txCtx, parentScope, child.parent.ID, domain.RunStateRunning, domain.RunStateWaiting, map[string]any{})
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
	if err := s.admitEventTrigger(txCtx, tx, child.parent.ProjectID); err != nil {
		return err
	}
	child.wait.EventKey = domain.SpawnAwaitEventKeyPrefix + child.run.ID
	if err := s.eventTriggerStore().CreateEventTrigger(txCtx, child.wait); err != nil {
		return fmt.Errorf("create await event trigger: %w", err)
	}
	return s.runIntakeStore().AwaitRunChild(txCtx, child.parent.ID)
}

// requireChildEnvironment keeps the run token of a run that belongs to an
// environment from starting a job outside it. A run in no environment is bound
// to none, like a project-wide key. A child in another project is allowed by
// the key the spawn named for that project, which carries its own environment.
func (s *Server) requireChildEnvironment(ctx context.Context, parentScope store.ProjectScope, child childRun) error {
	if child.job.ProjectID != child.parent.ProjectID {
		return nil
	}
	environmentID, err := s.runIntakeStore().GetRunEnvironmentID(ctx, parentScope, child.parent.ID)
	switch {
	case errors.Is(err, store.ErrRunNotFound):
		return huma.Error404NotFound("run not found")
	case err != nil:
		return internalError(child.failure, err)
	case environmentID != "" && environmentID != child.job.EnvironmentID:
		return huma.Error404NotFound("job not found")
	}
	return nil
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
