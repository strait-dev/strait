package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
	"strait/internal/store"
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
	// auditGroupQueue is the most events that wait for the committer, as in the API's
	// (auditAsyncBufferSize). Only a slow or absent database fills it.
	auditGroupQueue = 16384
)

// errAuditHeld tells a caller that its event waits in memory for the database to come back.
var errAuditHeld = errors.New("the database is away; the audit event waits in memory")

// errAuditQueueFull is why an event is lost that finds no room in an outage.
var errAuditQueueFull = errors.New("the database is away and the audit queue is full")

// auditAppender is what the group commit writes through. This package may not import
// internal/record, and its Append is a call of this method.
type auditAppender interface {
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
}

// auditGroup is the group commit of the worker lifecycle audit events of this node. Every project
// chain serializes its appends on one head lock, so a reconnect storm that appended once per stream
// queued behind that lock one entry at a time. A caller instead submits its event and waits: the
// committer takes everything queued, up to auditGroupBatch events, and appends it in one
// transaction, which locks each chain head once. A caller is released only after the transaction
// that holds its entry has committed, exactly as when it appended on its own, so no entry a caller was
// told is stored is lost to a crash.
//
// While the database is away the committer keeps its batch and tries it again, as the API's does, with
// the same decision about what an outage is (store.HoldForAuditDatabase). Callers then do not wait:
// submit returns errAuditHeld at once and the event stays in the queue, so neither a connect nor the
// cleanup of a stream hangs on the database. An event leaves memory only into the Record, or whole into
// the log and the lost counter: when the Record refuses it, when the shutdown budget is over, or when
// it finds the queue full in an outage. submit therefore belongs after the last point at which a stream
// can be refused.
//
// The batch bound is the API's audit drainer's (internal/api/audit_emit.go), and so is the append:
// both are record.Append, which is a call of store.Queries.AppendAuditEvents. The drainer lingers
// 20 ms for more events because it appends events that are already queued in memory and nobody waits on. Here a stream waits for its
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
	// room is closed, and replaced, when a full queue has room again.
	room chan struct{}
	// away is closed while the database is away, and replaced when it answers again.
	away         chan struct{}
	databaseAway bool

	// commitTimeout and shutdownBudget override auditGroupCommitTimeout and
	// auditGroupShutdownBudget when set; maxBatch, maxQueue and retryDelays override
	// auditGroupBatch, auditGroupQueue and store.AuditRetryDelays.
	commitTimeout  time.Duration
	shutdownBudget time.Duration
	maxBatch       int
	maxQueue       int
	retryDelays    []time.Duration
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
	return &auditGroup{
		appender: appender,
		wake:     make(chan struct{}, 1),
		room:     make(chan struct{}),
		away:     make(chan struct{}),
	}
}

// submit appends the event to its project's chain and returns once it is committed. When the
// committer is not running it appends the event itself, once. It returns errAuditHeld when the
// database is away and the event waits for it. If ctx ends while the event waits, submit returns the
// context's error, and the event may still be committed. Any other error means that the event is lost,
// and that it is logged and counted.
func (g *auditGroup) submit(ctx context.Context, event *domain.AuditEvent) error {
	// Every try writes this id, so a commit whose answer was lost cannot be stored a second time.
	if event.ID == "" {
		event.ID = uuid.Must(uuid.NewV7()).String()
	}
	req := &auditRequest{event: event, done: make(chan error, 1), queuedAt: time.Now()}
	away, queued, err := g.enqueue(ctx, req)
	if err != nil {
		return g.lose(ctx, "queue_full", event, err)
	}
	if !queued {
		if err := g.appendBatch(ctx, []*auditRequest{req}); err != nil {
			return g.lose(ctx, "write_failed", event, err)
		}
		return nil
	}

	select {
	case g.wake <- struct{}{}:
	default:
	}
	select {
	case err := <-req.done:
		recordWorkerAuditGroupWait(ctx, time.Since(req.queuedAt))
		return err
	case <-away:
		return errAuditHeld
	case <-ctx.Done():
		return ctx.Err()
	}
}

// enqueue puts the request in the queue. A full queue makes the caller wait for room, but not in an
// outage, when none would come. It reports false when the committer is not running, or has stopped.
func (g *auditGroup) enqueue(ctx context.Context, req *auditRequest) (away <-chan struct{}, queued bool, err error) {
	for {
		g.mu.Lock()
		if !g.running || g.closed {
			g.mu.Unlock()
			return nil, false, nil
		}
		room, away := g.room, g.away
		if len(g.queue) < g.queueLimit() {
			g.queue = append(g.queue, req)
			g.mu.Unlock()
			return away, true, nil
		}
		g.mu.Unlock()
		select {
		case <-room:
		case <-away:
			return nil, false, errAuditQueueFull
		case <-ctx.Done():
			return nil, false, fmt.Errorf("wait for room in the audit queue: %w", ctx.Err())
		}
	}
}

// noteAnswer records what an append says about the database. One that ran out of time says nothing.
func (g *auditGroup) noteAnswer(err error) {
	switch {
	case store.AuditDatabaseAway(err):
		g.setAway(true)
	case !store.AuditWriteUnanswered(err):
		g.setAway(false)
	}
}

// setAway releases the callers that wait when the database goes away, and has new ones wait again once
// it answers.
func (g *auditGroup) setAway(away bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.databaseAway == away {
		return
	}
	g.databaseAway = away
	if away {
		close(g.away)
		return
	}
	g.away = make(chan struct{})
}

// lose logs and counts an event that is stored nowhere, and returns why.
func (g *auditGroup) lose(ctx context.Context, reason string, event *domain.AuditEvent, cause error) error {
	store.LoseAuditEvent(context.WithoutCancel(ctx), grpcMetrics.auditLost, reason, event, cause, nil)
	return cause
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
	wasFull := len(g.queue) >= g.queueLimit()
	g.queue = g.queue[n:]
	if wasFull {
		close(g.room)
		g.room = make(chan struct{})
	}
	return batch, false
}

// commit appends the batch in one transaction and releases its callers. If the batch fails, its
// events are retried one project at a time and then one by one, so an event the store refuses fails
// alone. Each of these waits for a database that is away. A failed append stores nothing, and one
// whose answer was lost is recognized by the ids of its events, so a retry cannot store an event twice.
func (g *auditGroup) commit(ctx context.Context, batch []*auditRequest) {
	ctx, span := otel.Tracer("strait").Start(ctx, "grpc.audit_group.commit")
	defer span.End()
	span.SetAttributes(attribute.Int("audit.events", len(batch)))
	start := time.Now()

	err := g.appendHeld(ctx, batch)
	if err == nil {
		for _, req := range batch {
			req.done <- nil
		}
		recordWorkerAuditGroupCommit(ctx, len(batch), time.Since(start), nil)
		return
	}
	if ctx.Err() != nil {
		// The shutdown budget is over: no further try could store anything.
		for _, req := range batch {
			req.done <- g.lose(ctx, "write_failed", req.event, err)
		}
		return
	}
	slog.Warn("grpc audit group commit failed; appending by project", "events", len(batch), fieldError, err)
	failed := 0
	for _, group := range byProject(batch) {
		failed += g.commitProject(ctx, group)
	}
	recordWorkerAuditGroupCommit(ctx, len(batch), time.Since(start), err)
	if failed > 0 {
		span.SetAttributes(attribute.Int("audit.events_failed", failed))
	}
}

// commitProject appends the events of one project together, or one by one when that fails, releases
// their callers and returns how many are lost.
func (g *auditGroup) commitProject(ctx context.Context, group []*auditRequest) (failed int) {
	err := g.appendHeld(ctx, group)
	if err == nil {
		for _, req := range group {
			req.done <- nil
		}
		return 0
	}
	slog.Warn("grpc audit project commit failed; appending one by one", "events", len(group), fieldError, err)
	for _, req := range group {
		err := g.appendAlone(ctx, req)
		if err != nil {
			failed++
			err = g.lose(ctx, "write_failed", req.event, err)
		}
		req.done <- err
	}
	return failed
}

// appendHeld is appendBatch, again and again while the database is away. The end of ctx, which is the
// end of the shutdown budget, ends that.
func (g *auditGroup) appendHeld(ctx context.Context, reqs []*auditRequest) error {
	return store.HoldForAuditDatabase(ctx, g.delays(), len(reqs), func() error {
		err := g.appendBatch(ctx, reqs)
		g.noteAnswer(err)
		return err
	})
}

// appendAlone writes one event whose batch failed. It returns an error only when the Record refused the
// event or the shutdown budget is over. A database that gives no answer even to a single event is as
// good as away: the event is kept, and nobody waits for it.
func (g *auditGroup) appendAlone(ctx context.Context, req *auditRequest) error {
	for waits := 0; ; waits++ {
		err := g.appendHeld(ctx, []*auditRequest{req})
		// The event kept its id, so finding it means that an earlier try committed.
		if err == nil || errors.Is(err, store.ErrRecordEntryExists) {
			return nil
		}
		if ctx.Err() != nil || !store.AuditWriteUnanswered(err) {
			return err
		}
		if waits == 0 {
			slog.Warn("the database does not answer audit writes, audit events wait in memory", fieldError, err)
		}
		g.setAway(true)
		// The append after a wait that ctx ended fails at once.
		_ = store.WaitAuditRetry(ctx, g.delays(), waits)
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

func (g *auditGroup) queueLimit() int {
	if g.maxQueue > 0 {
		return g.maxQueue
	}
	return auditGroupQueue
}

func (g *auditGroup) delays() []time.Duration {
	if len(g.retryDelays) > 0 {
		return g.retryDelays
	}
	return store.AuditRetryDelays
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
