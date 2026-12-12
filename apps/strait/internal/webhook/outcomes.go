package webhook

import (
	"context"
	"sync"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

const outcomeWriteTimeout = 10 * time.Second

// batchOutcomeStore writes the outcomes of several claimed deliveries in one
// statement and returns the ids it wrote.
type batchOutcomeStore interface {
	UpdateClaimedWebhookDeliveries(ctx context.Context, deliveries []*domain.WebhookDelivery) ([]string, error)
}

type pendingOutcome struct {
	delivery *domain.WebhookDelivery
	written  bool
	err      error
	turn     chan bool // true: write the pending outcomes; false: yours is done
}

// outcomeWriter groups the outcomes that arrive while a write is under way into
// the next write. One waiting delivery at a time does the writing, so no
// outcome waits for a timer and the writer needs no goroutine of its own.
type outcomeWriter struct {
	mu      sync.Mutex
	pending []*pendingOutcome
	writing bool
}

// write stores the outcome of a claimed delivery and reports whether the claim
// still held the row.
func (w *outcomeWriter) write(ctx context.Context, store batchOutcomeStore, delivery *domain.WebhookDelivery) (bool, error) {
	crashpoint.Hit(crashpoint.WebhookAfterSend)
	outcome := &pendingOutcome{delivery: delivery, turn: make(chan bool, 1)}

	w.mu.Lock()
	w.pending = append(w.pending, outcome)
	lead := !w.writing
	w.writing = true
	w.mu.Unlock()

	if !lead && !<-outcome.turn {
		return outcome.written, outcome.err
	}

	w.mu.Lock()
	batch := w.pending
	w.pending = nil
	w.mu.Unlock()

	// An outcome already decided is written even when the worker is stopping.
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), outcomeWriteTimeout)
	defer cancel()
	writeOutcomes(writeCtx, store, batch)
	for _, other := range batch {
		if other != outcome {
			other.turn <- false
		}
	}

	w.mu.Lock()
	if len(w.pending) > 0 {
		w.pending[0].turn <- true
	} else {
		w.writing = false
	}
	w.mu.Unlock()

	return outcome.written, outcome.err
}

// writeOutcomes writes a batch, falling back to one statement per delivery so a
// row the database refuses does not hold back the others. The fallback shares
// the batch's deadline.
func writeOutcomes(ctx context.Context, store batchOutcomeStore, batch []*pendingOutcome) {
	deliveries := make([]*domain.WebhookDelivery, len(batch))
	for i, outcome := range batch {
		deliveries[i] = outcome.delivery
	}
	deliveryMetrics().outcomeBatchSize.Record(ctx, int64(len(batch)))
	ids, err := store.UpdateClaimedWebhookDeliveries(ctx, deliveries)
	if err != nil && len(batch) > 1 {
		for _, outcome := range batch {
			writeOutcomes(ctx, store, []*pendingOutcome{outcome})
		}
		return
	}

	written := make(map[string]bool, len(ids))
	for _, id := range ids {
		written[id] = true
	}
	for _, outcome := range batch {
		outcome.err = err
		outcome.written = err == nil && written[outcome.delivery.ID]
		if outcome.written {
			outcome.delivery.ClaimToken = ""
			outcome.delivery.LeaseExpiresAt = nil
		}
	}
}
