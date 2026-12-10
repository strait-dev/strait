package store

import (
	"context"
	"fmt"
)

// LockJobBatchCreate takes the project's batch create lock until tx ends. A
// batch holds each slug it inserted until it commits, so two batches with the
// same slugs in different orders would deadlock once for each item; they take
// turns instead. A single create takes no lock: it holds nothing while it waits.
// The model is specs/batch-create.
func LockJobBatchCreate(ctx context.Context, tx DBTX, projectID string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('job_batch_create:' || $1, 0))`, projectID); err != nil {
		return fmt.Errorf("lock job batch create: %w", err)
	}
	return nil
}
