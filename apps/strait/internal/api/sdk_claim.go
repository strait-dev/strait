package api

import (
	"context"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

type sdkClaimTransactioner interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
}

var _ sdkClaimTransactioner = (*store.Queries)(nil)

// enqueueForSDKRun creates a run on behalf of the run a token speaks for. The
// claim is held in the transaction that inserts, so a holder the run has moved
// past creates nothing.
func (s *Server) enqueueForSDKRun(ctx context.Context, parentRunID string, run *domain.JobRun) error {
	txer, ok := s.store.(sdkClaimTransactioner)
	if !ok {
		if err := s.ensureSDKRunActive(ctx, parentRunID); err != nil {
			return err
		}
		return s.queue.Enqueue(ctx, run)
	}
	return txer.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		if err := store.New(tx).HoldRunClaim(txCtx, parentRunID, runTokenAttemptFromContext(txCtx)); err != nil {
			return err
		}
		return s.queue.EnqueueInTx(txCtx, tx, run)
	})
}

// awaitedSpawnStore is what an awaited spawn writes besides the child run.
type awaitedSpawnStore interface {
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
}

// enqueueAwaitedForSDKRun is enqueueForSDKRun for a child its parent waits on. The parent's
// move to waiting, the child, and the event the parent waits on commit together, so a holder
// the run has moved past writes none of them and a parent never waits on an event that was not
// written. The move comes before the claim is held: it locks the run row, which two spawns that
// had both locked it shared would deadlock over.
func (s *Server) enqueueAwaitedForSDKRun(
	ctx context.Context,
	parent, run *domain.JobRun,
	wait *domain.EventTrigger,
) error {
	write := func(
		ctx context.Context,
		writes awaitedSpawnStore,
		hold func(context.Context) error,
		enqueue func(context.Context) error,
	) error {
		if parent.Status == domain.RunStateRunning {
			err := writes.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, map[string]any{})
			if err != nil {
				return fmt.Errorf("move parent run to waiting: %w", err)
			}
		}
		if err := hold(ctx); err != nil {
			return err
		}
		if err := enqueue(ctx); err != nil {
			return err
		}
		wait.EventKey = spawnAwaitEventKey(run.ID)
		if err := writes.CreateEventTrigger(ctx, wait); err != nil {
			return fmt.Errorf("create await event trigger: %w", err)
		}
		return nil
	}

	txer, ok := s.store.(sdkClaimTransactioner)
	if !ok {
		return write(ctx, s.store,
			func(ctx context.Context) error { return s.ensureSDKRunActive(ctx, parent.ID) },
			func(ctx context.Context) error { return s.queue.Enqueue(ctx, run) },
		)
	}
	return txer.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		txStore := store.New(tx)
		return write(txCtx, txStore,
			func(ctx context.Context) error {
				return txStore.HoldRunClaim(ctx, parent.ID, runTokenAttemptFromContext(ctx))
			},
			func(ctx context.Context) error { return s.queue.EnqueueInTx(ctx, tx, run) },
		)
	})
}

// spawnAwaitEventKey names the event a parent waits on for the child it spawned.
func spawnAwaitEventKey(childRunID string) string {
	return "spawn-await:" + childRunID
}
