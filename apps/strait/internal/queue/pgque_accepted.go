package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// EnqueueAcceptedBatchInTx does what EnqueueInTx does for every run, in a number
// of round trips that grows with the projects and routes in the batch, not with
// the runs: it spends each project's backpressure tokens, claims the keys and
// inserts in one pipeline, meters and sends the ready events.
//
// Any refusal fails the whole call, so the caller rolls the transaction back and
// enqueues the runs one at a time to learn which one was refused. A key whose
// window closed counts as held here; EnqueueInTx takes it over.
func (q *PgQueQueue) EnqueueAcceptedBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.EnqueueAcceptedBatchInTx")
	defer span.End()

	if len(runs) == 0 {
		return nil
	}
	sender, ok := tx.(batchSender)
	if !ok {
		return errors.New("enqueue accepted batch: transaction does not support batches")
	}
	normalizePgQueEnqueueStatuses(runs)
	if err := q.ensureRunRoutesCached(ctx, runs); err != nil {
		return err
	}
	if err := q.consumeBatchBackpressure(ctx, tx, runs); err != nil {
		return err
	}

	var batch pgx.Batch
	for _, run := range runs {
		insert, err := prepareRunEnqueue(run)
		if err != nil {
			return fmt.Errorf("enqueue accepted batch: %w", err)
		}
		if run.IdempotencyKey != "" {
			store.QueueJobTriggerKeyClaim(&batch, run.ProjectID, run.JobID, run.IdempotencyKey, run.ID)
		}
		batch.Queue(insert.SQL, insert.Args...)
	}
	results := sender.SendBatch(ctx, &batch)
	err := readAcceptedRuns(results, runs)
	if closeErr := results.Close(); err == nil && closeErr != nil {
		err = enqueueInsertError("enqueue accepted batch", closeErr)
	}
	if err != nil {
		return err
	}

	if err := q.admitRuns(ctx, tx, runs); err != nil {
		return err
	}
	return q.sendFreshReadyEvents(ctx, tx, runs)
}

// consumeBatchBackpressure spends one token per run, one statement per project.
// Projects are taken in order so that two batches cannot deadlock on them.
func (q *PgQueQueue) consumeBatchBackpressure(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if q.runWriter.backpressure == nil {
		return nil
	}
	perProject := map[string]int{}
	for _, run := range runs {
		perProject[run.ProjectID]++
	}
	projectIDs := make([]string, 0, len(perProject))
	for projectID := range perProject {
		projectIDs = append(projectIDs, projectID)
	}
	slices.SortFunc(projectIDs, strings.Compare)
	for _, projectID := range projectIDs {
		if err := q.runWriter.backpressure.TryConsumeNInTx(ctx, tx, projectID, perProject[projectID]); err != nil {
			if errors.Is(err, ErrEnqueueThrottled) {
				return err
			}
			return fmt.Errorf("enqueue accepted batch: backpressure: %w", err)
		}
	}
	return nil
}

// readAcceptedRuns reads, per run, the key claim when it has a key and then the
// insert.
func readAcceptedRuns(results pgx.BatchResults, runs []*domain.JobRun) error {
	for _, run := range runs {
		if run.IdempotencyKey != "" {
			var keyID, holder string
			err := results.QueryRow().Scan(&keyID, &holder)
			if errors.Is(err, pgx.ErrNoRows) {
				err = store.ErrJobNotFound
			}
			if err != nil {
				return enqueueInsertError("enqueue accepted batch: claim key", err)
			}
			if !strings.EqualFold(holder, run.ID) {
				return domain.ErrIdempotencyConflict
			}
		}
		if err := readInsertedRuns(results, []*domain.JobRun{run}); err != nil {
			return err
		}
	}
	return nil
}
