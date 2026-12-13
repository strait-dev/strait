package workers

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
)

const (
	// auditGroupBatch is the most events one commit carries.
	auditGroupBatch = 256
	// auditGroupCommitTimeout bounds one commit.
	auditGroupCommitTimeout = 10 * time.Second
	// auditGroupShutdownBudget bounds the commits of what is still queued when the node stops.
	// Past it the events left fail with the budget's error, so a database that does not answer
	// cannot hold the shutdown for one timeout per batch.
	auditGroupShutdownBudget = 10 * time.Second
)

// auditAppender is what the group commit writes through. internal/record is not importable from
// the gRPC package, and its Append is a call of this method.
type auditAppender interface {
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
}

// auditGroup is the group commit of the worker lifecycle audit events of this node. Every project
// chain serializes its appends on one head lock, so a reconnect storm that appended once per stream
// queued behind that lock one entry at a time. A caller instead submits its event and waits: the
// committer takes everything queued, up to auditGroupBatch events, and appends it in one
// transaction, which locks each chain head once. A caller is released only after the transaction
// that holds its entry has committed, exactly as when it appended on its own, so a stream is
// connected only after its entry is stored and no acknowledged entry is lost to a crash.
//
// The batch bound is the API's audit drainer's (internal/api/audit_emit.go), and so is the append:
// both are record.Append, which is a call of store.Queries.AppendAuditEvents. The drainer lingers 20 ms for more events because it appends
// events that are already queued in memory and nobody waits on. Here a stream waits for its
// entry, so a linger would add to every connect; there is no timer instead. An event that arrives
// while no commit is running is committed at once, and events that arrive during a commit go out
// together in the next one, so an idle node adds no delay and a storm batches by itself. Events
// keep the order they joined the queue, which is the order they are appended in within every
// project. specs/auditgroup models it.
type auditGroup struct {
	appender auditAppender

	mu sync.Mutex
	// queue holds the events waiting for the committer, oldest first.
	queue []*auditRequest
	// running is set while the committer runs; closed once it has stopped. Callers that find the
	// committer not running, or stopped, append on their own.
	running bool
	closed  bool
	// wake tells the committer the queue is not empty.
	wake chan struct{}

	// commitTimeout and shutdownBudget override auditGroupCommitTimeout and
	// auditGroupShutdownBudget when set; maxBatch overrides auditGroupBatch.
	commitTimeout  time.Duration
	shutdownBudget time.Duration
	maxBatch       int
}

// auditRequest is one event and the way back to the caller that waits for it.
type auditRequest struct {
	event *domain.AuditEvent
	// done receives the result once; buffered, so the committer never waits for a caller that left.
	done chan error
	// queuedAt is when the event joined the queue.
	queuedAt time.Time
}

func newAuditGroup(appender auditAppender) *auditGroup {
	return &auditGroup{appender: appender, wake: make(chan struct{}, 1)}
}

// submit appends the event to its project's chain and returns once it is committed. When the
// committer is not running it appends the event itself. If ctx ends while the event waits, submit
// returns the context's error, and the event may still be committed.
func (g *auditGroup) submit(ctx context.Context, event *domain.AuditEvent) error {
	g.mu.Lock()
	if !g.running || g.closed {
		g.mu.Unlock()
		return g.appender.AppendAuditEvents(ctx, event)
	}
	req := &auditRequest{event: event, done: make(chan error, 1), queuedAt: time.Now()}
	g.queue = append(g.queue, req)
	g.mu.Unlock()

	select {
	case g.wake <- struct{}{}:
	default:
	}
	select {
	case err := <-req.done:
		recordWorkerAuditGroupWait(ctx, time.Since(req.queuedAt))
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run commits queued events until ctx ends, then commits what is left within the shutdown budget
// and closes the queue. After it returns, submit appends on its own.
func (g *auditGroup) run(ctx context.Context) {
	g.mu.Lock()
	g.running = true
	g.mu.Unlock()

	// Commits run on a context that outlives ctx, so a commit in flight when the node stops still
	// finishes. The shutdown budget, counted from the stop, ends it and the commits after it.
	commitCtx, cancelCommits := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelCommits()
	var budgetTimer atomic.Pointer[time.Timer]
	stopWatch := context.AfterFunc(ctx, func() {
		budgetTimer.Store(time.AfterFunc(g.budget(), cancelCommits))
	})
	defer func() {
		stopWatch()
		if timer := budgetTimer.Load(); timer != nil {
			timer.Stop()
		}
	}()

	for ctx.Err() == nil {
		batch, _ := g.take(false)
		if len(batch) > 0 {
			g.commit(commitCtx, batch)
			continue
		}
		select {
		case <-g.wake:
		case <-ctx.Done():
		}
	}
	// Commit what is left, then close the queue.
	for {
		batch, closed := g.take(true)
		if closed {
			return
		}
		g.commit(commitCtx, batch)
	}
}

// take removes up to a batch of events from the queue. When stopping and nothing is queued it
// closes the queue in the same critical section that submit enqueues under, so no event is left
// behind a committer that has gone.
func (g *auditGroup) take(stopping bool) (batch []*auditRequest, closed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.queue) == 0 {
		if stopping {
			g.closed = true
			return nil, true
		}
		return nil, false
	}
	n := min(len(g.queue), g.batchLimit())
	batch = append(batch, g.queue[:n]...)
	g.queue = g.queue[n:]
	return batch, false
}

// commit appends the batch in one transaction and releases its callers. If the batch fails, its
// events are retried one project at a time and then one by one, so an event the store refuses fails
// alone. A failed append stores nothing, so a retry cannot store an event twice.
func (g *auditGroup) commit(ctx context.Context, batch []*auditRequest) {
	ctx, span := otel.Tracer("strait").Start(ctx, "grpc.audit_group.commit")
	defer span.End()
	span.SetAttributes(attribute.Int("audit.events", len(batch)))
	start := time.Now()

	err := g.appendBatch(ctx, batch)
	if err == nil {
		for _, req := range batch {
			req.done <- nil
		}
		recordWorkerAuditGroupCommit(ctx, len(batch), time.Since(start), nil)
		return
	}
	slog.Warn("grpc audit group commit failed; appending by project", "events", len(batch), fieldError, err)
	failed := 0
	for _, group := range byProject(batch) {
		groupErr := g.appendBatch(ctx, group)
		if groupErr == nil {
			for _, req := range group {
				req.done <- nil
			}
			continue
		}
		for _, req := range group {
			eventErr := g.appendBatch(ctx, []*auditRequest{req})
			if eventErr != nil {
				failed++
			}
			req.done <- eventErr
		}
	}
	recordWorkerAuditGroupCommit(ctx, len(batch), time.Since(start), err)
	if failed > 0 {
		span.SetAttributes(attribute.Int("audit.events_failed", failed))
	}
}

// appendBatch is one transaction for the events of reqs. A panic in the store is an error for the
// callers, not the end of the committer.
func (g *auditGroup) appendBatch(ctx context.Context, reqs []*auditRequest) (err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("grpc audit group append panicked", "events", len(reqs), "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("audit group append panicked: %v", r)
		}
	}()
	events := make([]*domain.AuditEvent, len(reqs))
	for i, req := range reqs {
		events[i] = req.event
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout())
	defer cancel()
	return g.appender.AppendAuditEvents(ctx, events...)
}

// byProject splits a batch into one batch per project, each in queue order, in the order the
// projects first appear.
func byProject(batch []*auditRequest) [][]*auditRequest {
	index := make(map[string]int)
	var groups [][]*auditRequest
	for _, req := range batch {
		i, ok := index[req.event.ProjectID]
		if !ok {
			i = len(groups)
			index[req.event.ProjectID] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], req) //nolint:nilaway // i indexes a group that was just found or appended
	}
	return groups
}

func (g *auditGroup) batchLimit() int {
	if g.maxBatch > 0 {
		return g.maxBatch
	}
	return auditGroupBatch
}

func (g *auditGroup) timeout() time.Duration {
	if g.commitTimeout > 0 {
		return g.commitTimeout
	}
	return auditGroupCommitTimeout
}

func (g *auditGroup) budget() time.Duration {
	if g.shutdownBudget > 0 {
		return g.shutdownBudget
	}
	return auditGroupShutdownBudget
}
