package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// The coalescer is a group commit for the moves that finish runs: callers that arrive close
// together share one statement and one commit. A caller that finds no write under way is written
// at once, alone; while one is under way, the callers that follow wait up to one window for each
// other. It owns no goroutine. The first caller of a batch leads it: it waits, writes the batch
// and hands every caller its own result. So a completion is only ever held in memory by a caller
// that is still waiting for it, and draining the callers drains the coalescer.

const (
	// completionBatchMax and completionBatchBytes keep one statement, and the row locks it
	// holds, small.
	completionBatchMax   = 128
	completionBatchBytes = 4 << 20
	// completionFlushTimeout bounds a write that no caller's context can end.
	completionFlushTimeout = 30 * time.Second
)

// errCompletionNotWritten answers the callers of a batch whose leader did not return.
var errCompletionNotWritten = errors.New("completion batch was not written")

// runMover writes a batch of moves; store.Queries is the implementation.
type runMover interface {
	MoveRuns(ctx context.Context, moves []store.RunMove) ([]error, error)
}

var _ runMover = (*store.Queries)(nil)

type completionCoalescer struct {
	mover   runMover
	window  time.Duration
	metrics *telemetry.Metrics

	mu         sync.Mutex
	open       *completionBatch // the batch that takes callers, or nil
	draining   bool
	unfinished int           // batches opened and not yet answered
	idle       chan struct{} // closed when unfinished returns to zero; nil unless a drain waits
}

type completionBatch struct {
	moves []store.RunMove
	bytes int
	// closed is closed when the batch takes no more callers before its window ends.
	closed chan struct{}
	// done is closed when results is final.
	done    chan struct{}
	results []error
}

// newCompletionCoalescer returns a coalescer that holds a batch open for at most window. A
// window of zero or less writes every move on its own. metrics may be nil.
func newCompletionCoalescer(mover runMover, window time.Duration, metrics *telemetry.Metrics) *completionCoalescer {
	return &completionCoalescer{mover: mover, window: window, metrics: metrics}
}

// submit writes move with the moves of other callers and returns this move's result. A caller
// whose context ends before it joins a batch writes nothing; after that it waits for the result,
// because the write goes ahead without it.
func (c *completionCoalescer) submit(ctx context.Context, move store.RunMove) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	batch := c.open
	leader := batch == nil
	alone := false
	if leader {
		batch = &completionBatch{closed: make(chan struct{}), done: make(chan struct{})}
		c.open = batch
		// With no other batch unanswered there is nothing to wait behind.
		alone = c.unfinished == 0
		c.unfinished++
	}
	index := len(batch.moves)
	batch.moves = append(batch.moves, move)
	batch.bytes += completionBytes(move)
	if alone || c.window <= 0 || c.draining || len(batch.moves) >= completionBatchMax || batch.bytes >= completionBatchBytes {
		c.closeOpenLocked()
	}
	c.mu.Unlock()

	if leader {
		c.lead(ctx, batch)
	}
	<-batch.done
	return batch.results[index]
}

// closeOpenLocked stops the open batch from taking callers and ends its leader's wait.
func (c *completionCoalescer) closeOpenLocked() {
	if c.open == nil {
		return
	}
	close(c.open.closed)
	c.open = nil
}

func (c *completionCoalescer) lead(ctx context.Context, batch *completionBatch) {
	if c.window > 0 {
		timer := time.NewTimer(c.window)
		select {
		case <-batch.closed:
		case <-timer.C:
		}
		timer.Stop()
	}

	c.mu.Lock()
	if c.open == batch {
		c.closeOpenLocked()
	}
	moves := batch.moves
	c.mu.Unlock()

	// Followers must be answered even if the write panics.
	batch.results = make([]error, len(moves))
	for i := range batch.results {
		batch.results[i] = errCompletionNotWritten
	}
	defer c.finish(batch)

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), completionFlushTimeout)
	defer cancel()
	started := time.Now()
	if len(moves) > 1 {
		crashpoint.Hit(crashpoint.WorkerBeforeCompletionBatch)
	}
	c.apply(writeCtx, moves, batch.results)
	if len(moves) > 1 {
		crashpoint.Hit(crashpoint.WorkerAfterCompletionBatch)
	}
	if c.metrics != nil {
		c.metrics.CompletionBatchItems.Record(writeCtx, int64(len(moves)))
		c.metrics.CompletionFlushDuration.Record(writeCtx, time.Since(started).Seconds())
	}
}

// apply writes moves and sets results. A statement fails as a whole on one value the database
// refuses, so a batch that fails for a reason a retry would not cure is written one move at a
// time: only the move that carries the value fails. Writing a move again is safe.
func (c *completionCoalescer) apply(ctx context.Context, moves []store.RunMove, results []error) {
	rows, err := c.mover.MoveRuns(ctx, moves)
	if err == nil {
		copy(results, rows)
		return
	}
	if len(moves) == 1 || ctx.Err() != nil || isRetryableTerminalCompletionError(err) {
		for i := range results {
			results[i] = err
		}
		return
	}
	if c.metrics != nil {
		c.metrics.CompletionBatchSplits.Add(ctx, 1)
	}
	for i := range moves {
		rows, err := c.mover.MoveRuns(ctx, moves[i:i+1])
		if err != nil {
			results[i] = err
			continue
		}
		results[i] = rows[0]
	}
}

func (c *completionCoalescer) finish(batch *completionBatch) {
	close(batch.done)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.unfinished--
	if c.unfinished == 0 && c.idle != nil {
		close(c.idle)
		c.idle = nil
	}
}

// hurry ends the window of the open batch and makes every later batch immediate.
func (c *completionCoalescer) hurry() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.draining = true
	c.closeOpenLocked()
}

// drain hurries, then waits until no batch is unanswered or ctx ends. Callers that submit after
// it returns are still written.
func (c *completionCoalescer) drain(ctx context.Context) error {
	c.hurry()
	c.mu.Lock()
	if c.unfinished == 0 {
		c.mu.Unlock()
		return nil
	}
	if c.idle == nil {
		c.idle = make(chan struct{})
	}
	idle := c.idle
	c.mu.Unlock()

	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// completionBytes is the size of the values of a move that a customer chose.
func completionBytes(move store.RunMove) int {
	size := 0
	for _, value := range move.Fields {
		switch typed := value.(type) {
		case json.RawMessage:
			size += len(typed)
		case []byte:
			size += len(typed)
		case string:
			size += len(typed)
		}
	}
	for i := range move.Deliveries {
		size += len(move.Deliveries[i].Delivery.Payload)
	}
	return size
}
