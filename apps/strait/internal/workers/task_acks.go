package workers

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"

	"strait/internal/store"
	"strait/internal/telemetry"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const (
	// ackFlushInterval is how long an acknowledgement waits for others, and for the result that makes a
	// write of its own unnecessary.
	ackFlushInterval = 100 * time.Millisecond
	// ackRetryInterval is the wait after a write the database did not take.
	ackRetryInterval = time.Second
	// ackStatementTimeout bounds one write.
	ackStatementTimeout = 5 * time.Second
	// ackBatch is the most acknowledgements of one statement.
	ackBatch = 256
	// maxPendingAcks bounds what waits in memory. Only a database that is away fills it.
	maxPendingAcks = 16384
	// maxAckAge is how long an acknowledgement is worth a write that keeps failing.
	maxAckAge = time.Minute
)

// ackStore writes acknowledgements; store.Queries is the implementation.
type ackStore interface {
	AcknowledgeWorkerTasks(ctx context.Context, scope store.ProjectScope, acks []store.WorkerAck) error
}

var _ ackStore = (*store.Queries)(nil)

// taskAcks holds the acknowledgements of this node until its loop writes them, those of a project in one statement. Nothing
// waits for one: it only says on the row that a worker has the task, so a crash may lose it. The result of a
// task takes its acknowledgement along, and a task that is answered within a flush interval never costs a write
// for it. A nil taskAcks records nothing.
type taskAcks struct {
	store ackStore

	mu sync.Mutex
	// pending is when each acknowledgement arrived.
	pending map[ackKey]time.Time
	// wake tells the loop that pending is not empty.
	wake chan struct{}
}

// ackKey names an acknowledged task by who took it. taskID is empty when the worker named only the run.
type ackKey struct{ projectID, workerID, runID, taskID string }

func newTaskAcks(s ackStore) *taskAcks {
	return &taskAcks{store: s, pending: make(map[ackKey]time.Time), wake: make(chan struct{}, 1)}
}

// add notes an acknowledgement. It never blocks and never writes.
func (a *taskAcks) add(ctx context.Context, key ackKey, now time.Time) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, known := a.pending[key]; known {
		return
	}
	if len(a.pending) >= maxPendingAcks {
		recordWorkerAcks(ctx, ackDropped, 1)
		return
	}
	a.pending[key] = now
	a.signal()
}

func (a *taskAcks) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// take removes the acknowledgement of a task whose result has arrived and returns when it came, or the zero
// time when none is pending. The result writes it with the rest of the row.
func (a *taskAcks) take(ctx context.Context, key ackKey) time.Time {
	if a == nil {
		return time.Time{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	byRun := key
	byRun.taskID = ""
	at, found := a.pending[key]
	if older, ok := a.pending[byRun]; ok && (!found || older.Before(at)) {
		at, found = older, true
	}
	if !found {
		return time.Time{}
	}
	delete(a.pending, key)
	delete(a.pending, byRun)
	recordWorkerAcks(ctx, ackMerged, 1)
	return at
}

// run writes what waits until ctx ends, and what is left then.
func (a *taskAcks) run(ctx context.Context) {
	wait := time.NewTimer(ackFlushInterval)
	defer wait.Stop()
	for {
		select {
		case <-ctx.Done():
			a.flushSafely(context.WithoutCancel(ctx))
			return
		case <-a.wake:
		}
		wait.Reset(ackFlushInterval)
		select {
		case <-ctx.Done():
			continue
		case <-wait.C:
		}
		if a.flushSafely(ctx) {
			continue
		}
		wait.Reset(ackRetryInterval)
		select {
		case <-ctx.Done():
		case <-wait.C:
		}
	}
}

// flushSafely is flush for the loop: a pass that panics is logged, and the next one runs.
func (a *taskAcks) flushSafely(ctx context.Context) (ok bool) {
	telemetry.RunRecovered("grpc worker acks", func() { ok = a.flush(ctx) })
	return ok
}

// flush makes one pass over everything that waits. It is false when the database did not take a write; the
// acknowledgements of that write and the ones after it wait for the next pass.
func (a *taskAcks) flush(ctx context.Context) bool {
	now := time.Now()
	a.mu.Lock()
	projects := make(map[string][]ackKey)
	for key, at := range a.pending {
		if now.Sub(at) > maxAckAge {
			delete(a.pending, key)
			recordWorkerAcks(ctx, ackDropped, 1)
			continue
		}
		projects[key.projectID] = append(projects[key.projectID], key)
	}
	a.mu.Unlock()

	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if len(a.pending) > 0 {
			a.signal()
		}
	}()
	for projectID, keys := range projects {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			slog.ErrorContext(ctx, "grpc ack: acknowledgements of no project", fieldError, err)
			continue
		}
		for _, batch := range lo.Chunk(keys, ackBatch) {
			if err := a.write(ctx, scope, batch); err != nil {
				slog.WarnContext(ctx, "grpc ack: acknowledgements not stored, trying again", "acks", len(batch), fieldError, err)
				return false
			}
		}
	}
	return true
}

// write stores one batch of a project. It runs on the scope of that project, because a worker chose the ids in it. A task that another transaction holds is left for the next pass, and the batch is
// written in halves to find it, so one held row does not keep the others back.
func (a *taskAcks) write(ctx context.Context, scope store.ProjectScope, keys []ackKey) error {
	now := time.Now()
	a.mu.Lock()
	acks := make([]store.WorkerAck, 0, len(keys))
	written := make([]ackKey, 0, len(keys))
	for _, key := range keys {
		// A result may have taken it since the pass began.
		if at, waits := a.pending[key]; waits {
			acks = append(acks, store.WorkerAck{WorkerID: key.workerID, RunID: key.runID, TaskID: key.taskID, Age: now.Sub(at)})
			written = append(written, key)
		}
	}
	a.mu.Unlock()
	if len(acks) == 0 {
		return nil
	}

	statement, cancel := context.WithTimeout(ctx, ackStatementTimeout)
	err := a.store.AcknowledgeWorkerTasks(statement, scope, acks)
	cancel()
	switch {
	case errors.Is(err, store.ErrWorkerTaskLocked) && len(written) > 1:
		half := len(written) / 2
		return errors.Join(a.write(ctx, scope, written[:half]), a.write(ctx, scope, written[half:]))
	case errors.Is(err, store.ErrWorkerTaskLocked):
		return nil
	case err != nil:
		return err
	}
	recordWorkerAcks(ctx, ackStored, len(written))
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, key := range written {
		delete(a.pending, key)
	}
	return nil
}

// handleAck notes that the worker took a task. The loop of taskAcks writes it, so an acknowledgement never holds
// up what the stream receives next.
func (s *workerService) handleAck(ctx context.Context, workerID, projectID string, ack *workerv1.Acknowledged) {
	if ack.GetId() == "" {
		return
	}
	ctx, span := s.startMessageSpan(ctx, workerMessageAck, projectID, workerID, ack.GetId())
	defer span.End()
	// The rows are found by uuid, and a text that is none names no task.
	runID, err := uuid.Parse(ack.GetId())
	key := ackKey{projectID: projectID, workerID: workerID, runID: runID.String()}
	if err == nil && ack.GetAssignmentId() != "" {
		var taskID uuid.UUID
		taskID, err = uuid.Parse(ack.GetAssignmentId())
		key.taskID = taskID.String()
	}
	if err != nil {
		slog.DebugContext(ctx, "grpc ack: names no task", fieldWorkerID, workerID, fieldError, err)
		return
	}
	s.acks.add(ctx, key, time.Now())
}
