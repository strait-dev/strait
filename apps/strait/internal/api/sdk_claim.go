package api

import (
	"context"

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
