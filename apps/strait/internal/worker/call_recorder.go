package worker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"strait/internal/store"
)

const (
	// callRecordBatchMax keeps one statement, and the attempt locks it holds, small.
	callRecordBatchMax = 128
	// callRecordTimeout bounds a write that no caller's context can end.
	callRecordTimeout = 30 * time.Second
)

var (
	callRecordScope = store.NewSystemScope("worker-dispatch")

	// errCallsNotRecorded answers the callers of a batch whose leader did not return.
	errCallsNotRecorded = errors.New("call record batch was not written")
)

// callStore records calls; store.Queries is the implementation.
type callStore interface {
	RecordCallSent(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) (bool, error)
	RecordCallsSent(ctx context.Context, system store.SystemScope, calls []store.SentCall) ([]bool, error)
}

// callRecorder is a group commit for the records written right before a call. One statement is
// under way at a time: a call that finds none is recorded at once, and the calls that arrive
// while one is under way share the next. A claim starts several runs together, so most of them
// do. No call waits for company, only for the statement ahead of it, and the statement never
// waits for a lock (store.RecordCallsSent), so one locked run cannot hold back the others. It
// owns no goroutine: the first caller of a batch writes it. The zero value is ready to use.
type callRecorder struct {
	mu      sync.Mutex
	writing bool
	waiting []*callBatch // in the order they are written; only the last takes callers
}

type callBatch struct {
	calls []store.SentCall
	// turn is closed when the statement ahead of the batch is done.
	turn chan struct{}
	// done is closed when recorded and err are final.
	done     chan struct{}
	recorded []bool
	err      error
}

// record records that call is about to go out, and reports false when no open attempt of the run
// took the record. A caller whose context ends before it joins a batch records nothing.
func (c *callRecorder) record(ctx context.Context, calls callStore, call store.SentCall) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	batch, index := c.join(call)
	if index == 0 {
		c.write(ctx, calls, batch)
	}
	<-batch.done
	if batch.err == nil {
		return batch.recorded[index], nil
	}
	// The batch failed as a whole, most often because another transaction holds one of its
	// attempts. Each call is then recorded on its own, and only the one that is locked waits.
	return calls.RecordCallSent(ctx, call.Scope, call.RunID, call.Claim, call.Via)
}

func (c *callRecorder) join(call store.SentCall) (batch *callBatch, index int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := len(c.waiting); n > 0 && len(c.waiting[n-1].calls) < callRecordBatchMax {
		batch = c.waiting[n-1]
		batch.calls = append(batch.calls, call)
		return batch, len(batch.calls) - 1
	}
	batch = &callBatch{
		calls: []store.SentCall{call}, turn: make(chan struct{}), done: make(chan struct{}), err: errCallsNotRecorded,
	}
	if c.writing {
		c.waiting = append(c.waiting, batch)
	} else {
		c.writing = true
		close(batch.turn)
	}
	return batch, 0
}

func (c *callRecorder) write(ctx context.Context, calls callStore, batch *callBatch) {
	<-batch.turn
	// The next batch has its turn, and the callers of this one their answer, even after a panic.
	defer close(batch.done)
	defer c.next()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callRecordTimeout)
	defer cancel()
	batch.recorded, batch.err = calls.RecordCallsSent(ctx, callRecordScope, batch.calls)
}

// next gives the turn to the batch that has waited longest, which then takes no more callers.
func (c *callRecorder) next() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.waiting) == 0 {
		c.writing = false
		return
	}
	batch := c.waiting[0]
	c.waiting = slices.Delete(c.waiting, 0, 1)
	close(batch.turn)
}
