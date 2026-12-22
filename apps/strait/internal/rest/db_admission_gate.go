package rest

import (
	"bufio"
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"sync"
	"time"
)

// dbAdmissionClass splits requests by how they use the database. A write holds
// one connection from its first statement to its commit. A read takes a
// connection per statement.
type dbAdmissionClass int

const (
	dbAdmissionRead dbAdmissionClass = iota
	dbAdmissionWrite
	dbAdmissionClassCount
)

func (c dbAdmissionClass) String() string {
	if c == dbAdmissionRead {
		return "read"
	}
	return "write"
}

func dbAdmissionClassOf(r *http.Request) dbAdmissionClass {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return dbAdmissionRead
	default:
		return dbAdmissionWrite
	}
}

const (
	// dbAdmissionRecheckInterval is how often a queue that is not moving looks
	// at the pool again. Releases wake it sooner; this covers connections held
	// by work that never passes the gate (the audit drain, the scheduler in all
	// mode), which free without a release here.
	dbAdmissionRecheckInterval = 2 * time.Millisecond

	// dbAdmissionMaxRetryAfterSeconds keeps a stale or huge service estimate
	// from telling clients to stay away for minutes.
	dbAdmissionMaxRetryAfterSeconds = 30

	// dbAdmissionMaxQueuePerSlot bounds the line when no hold time is known yet,
	// so that a burst before the first release cannot queue without limit.
	dbAdmissionMaxQueuePerSlot = 32

	// dbAdmissionServiceWeight is the share of each new hold time in the moving
	// average the queue estimates its drain time from.
	dbAdmissionServiceWeight = 8

	// occupancyEpsilon keeps a share that is a whole number of connections from
	// rounding up for the sake of a floating point error.
	occupancyEpsilon = 1e-6

	dbBackpressureReasonQueueDepth dbBackpressureReason = "queue_depth"
	dbBackpressureReasonCanceled   dbBackpressureReason = "canceled"
)

// dbAdmissionConfig is what a gate needs: the pool it guards, the share of the
// pool each class may occupy, and how long a request may wait for a slot.
type dbAdmissionConfig struct {
	Stats          func() PoolBackpressureStats
	ReadThreshold  float64
	WriteThreshold float64
	// MaxWait bounds the wait for a slot. Zero or less sheds a request that
	// finds the pool full without waiting.
	MaxWait time.Duration
	// MaxQueuePerSlot bounds the line behind each slot. Zero takes
	// dbAdmissionMaxQueuePerSlot.
	MaxQueuePerSlot int
}

// dbAdmissionGate holds each class to a share of the connection pool. A request
// that finds its class full waits in line for a slot for at most MaxWait. A
// request that cannot be served within that time is shed, and sooner when the
// line is already too long to drain in time, so overload shows up as a short
// wait or an early 429 instead of a pile of requests inside the pool.
//
// A slot is held to the first byte of the response at the latest. By then the
// request has finished its database work (a write buffers its response until
// after commit), so a long stream or upgrade does not keep a slot. A request with
// a transaction holds it only while the transaction has a connection: see dbSlot.
type dbAdmissionGate struct {
	stats      func() PoolBackpressureStats
	thresholds [dbAdmissionClassCount]float64
	maxWait    time.Duration
	// maxQueuePerSlot bounds the line whatever the estimate of its drain time says.
	maxQueuePerSlot int

	lanes [dbAdmissionClassCount]dbAdmissionLane
}

type dbAdmissionLane struct {
	mu       sync.Mutex
	inflight int
	queue    []*dbAdmissionWaiter
	// service is a moving average of how long a slot is held. Together with the
	// queue length it predicts how long a new request would wait.
	service time.Duration
	// recheck is set while a timer is pending to look at a queue that has no
	// release coming.
	recheck bool
}

type dbAdmissionWaiter struct {
	granted chan struct{}
	// admitted is set under the lane lock when the waiter takes a slot.
	admitted bool
}

func newDBAdmissionGate(cfg dbAdmissionConfig) *dbAdmissionGate {
	g := &dbAdmissionGate{stats: cfg.Stats, maxWait: cfg.MaxWait, maxQueuePerSlot: cfg.MaxQueuePerSlot}
	if g.maxQueuePerSlot <= 0 {
		g.maxQueuePerSlot = dbAdmissionMaxQueuePerSlot
	}
	g.thresholds[dbAdmissionRead] = cfg.ReadThreshold
	g.thresholds[dbAdmissionWrite] = cfg.WriteThreshold
	return g
}

// dbAdmissionVerdict is the outcome of one acquire.
type dbAdmissionVerdict struct {
	Admitted bool
	Reason   dbBackpressureReason
	// Waited is the time spent in line, whether or not a slot came.
	Waited time.Duration
	// QueueDepth is the number of requests in line ahead at the decision.
	QueueDepth int
	// RetryAfterSeconds is the drain time of the line, for a shed request.
	RetryAfterSeconds int
}

// dbAdmissionTicket is one held slot. Release is safe to call more than once.
type dbAdmissionTicket struct {
	gate  *dbAdmissionGate
	class dbAdmissionClass
	since time.Time
	once  sync.Once
}

// Release gives the slot back and lets the next request in line in.
func (t *dbAdmissionTicket) Release() { t.end(true) }

// withdraw is Release for a slot that did no database work, whose hold time says nothing.
func (t *dbAdmissionTicket) withdraw() { t.end(false) }

func (t *dbAdmissionTicket) end(measured bool) {
	if t == nil || t.gate == nil {
		return
	}
	t.once.Do(func() {
		hold := time.Since(t.since)
		lane := &t.gate.lanes[t.class]
		lane.mu.Lock()
		if lane.inflight > 0 {
			lane.inflight--
		}
		switch {
		case !measured:
		case lane.service == 0:
			lane.service = hold
		default:
			lane.service += (hold - lane.service) / dbAdmissionServiceWeight
		}
		lane.mu.Unlock()
		t.gate.pump(t.class)
	})
}

// capacity returns how many requests of a class may be in flight: its share of the
// pool, rounded up so that a small pool refuses nothing below the threshold. ok is
// false when the pool size is not known, in which case nothing is held back.
func (g *dbAdmissionGate) capacity(class dbAdmissionClass, stats PoolBackpressureStats) (limit int, ok bool) {
	if stats.MaxConns <= 0 {
		return 0, false
	}
	limit = int(math.Ceil(float64(stats.MaxConns)*g.thresholds[class] - occupancyEpsilon))
	return max(limit, 1), true
}

// admissibleLocked reports whether one more request of the lane may start: the
// class has a free slot, the pool as a whole is not over the class's share, and it
// has a connection left to give.
func (l *dbAdmissionLane) admissibleLocked(limit int, stats PoolBackpressureStats) bool {
	return l.inflight < limit && int(stats.AcquiredConns) <= min(limit, int(stats.MaxConns)-1)
}

// drainLocked estimates how long a request that joins the line behind depth
// others waits for its slot.
func (l *dbAdmissionLane) drainLocked(depth, limit int) time.Duration {
	if l.service <= 0 || limit <= 0 {
		return 0
	}
	return time.Duration(int64(depth+1) * int64(l.service) / int64(limit))
}

func drainRetryAfterSeconds(drain time.Duration) int {
	seconds := int((drain + time.Second - 1) / time.Second)
	return min(max(seconds, 1), dbAdmissionMaxRetryAfterSeconds)
}

// retryAfter is the drain time of the line a request of the class would join,
// in whole seconds.
func (g *dbAdmissionGate) retryAfter(class dbAdmissionClass) int {
	limit, bounded := g.capacity(class, g.stats())
	if !bounded {
		return 1
	}
	lane := &g.lanes[class]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	return drainRetryAfterSeconds(lane.drainLocked(len(lane.queue), limit))
}

func (g *dbAdmissionGate) acquire(ctx context.Context, class dbAdmissionClass) (*dbAdmissionTicket, dbAdmissionVerdict) {
	stats := g.stats()
	limit, bounded := g.capacity(class, stats)
	if !bounded {
		return &dbAdmissionTicket{}, dbAdmissionVerdict{Admitted: true}
	}

	lane := &g.lanes[class]
	lane.mu.Lock()
	if len(lane.queue) == 0 && lane.admissibleLocked(limit, stats) {
		lane.inflight++
		lane.mu.Unlock()
		return g.ticket(class), dbAdmissionVerdict{Admitted: true}
	}

	if refusal, refused := g.refusalLocked(lane, limit); refused {
		lane.mu.Unlock()
		return nil, refusal
	}

	depth := len(lane.queue)
	waiter := &dbAdmissionWaiter{granted: make(chan struct{})}
	lane.queue = append(lane.queue, waiter)
	lane.mu.Unlock()
	g.armRecheck(class)

	return g.await(ctx, class, waiter, limit, depth)
}

// refusalLocked is the refusal of a request that finds no free slot and may not join the line either.
func (g *dbAdmissionGate) refusalLocked(lane *dbAdmissionLane, limit int) (verdict dbAdmissionVerdict, refused bool) {
	depth := len(lane.queue)
	drain := lane.drainLocked(depth, limit)
	verdict = dbAdmissionVerdict{QueueDepth: depth, RetryAfterSeconds: drainRetryAfterSeconds(drain)}
	switch {
	case g.maxWait <= 0:
		verdict.Reason = dbBackpressureReasonOccupancy
	// The estimate says how fast a line drains, so it counts only behind one. A request that finds
	// nobody waiting joins: when the last requests were slow, a cold start or one long write, the
	// estimate stayed high with nothing to correct it, and refused requests at an idle gate.
	case depth > 0 && drain > g.maxWait, depth >= limit*g.maxQueuePerSlot:
		verdict.Reason = dbBackpressureReasonQueueDepth
	default:
		return dbAdmissionVerdict{}, false
	}
	return verdict, true
}

// look reports whether acquire would refuse a request now without a wait. It takes no slot and no place in
// the line: a request that joins the line later must not stand in it twice, or the line looks twice as long
// as it is and refuses requests that it had time for.
func (g *dbAdmissionGate) look(class dbAdmissionClass) (refusal dbAdmissionVerdict, refused bool) {
	stats := g.stats()
	limit, bounded := g.capacity(class, stats)
	if !bounded {
		return dbAdmissionVerdict{}, false
	}
	lane := &g.lanes[class]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if len(lane.queue) == 0 && lane.admissibleLocked(limit, stats) {
		return dbAdmissionVerdict{}, false
	}
	return g.refusalLocked(lane, limit)
}

// await waits for a queued request's slot, and leaves the queue when the wait or
// the request ends first.
func (g *dbAdmissionGate) await(ctx context.Context, class dbAdmissionClass, waiter *dbAdmissionWaiter, limit, depth int) (*dbAdmissionTicket, dbAdmissionVerdict) {
	start := time.Now()
	timer := time.NewTimer(g.maxWait)
	defer timer.Stop()
	select {
	case <-waiter.granted:
		return g.ticket(class), dbAdmissionVerdict{Admitted: true, Waited: time.Since(start), QueueDepth: depth}
	case <-timer.C:
	case <-ctx.Done():
	}

	lane := &g.lanes[class]
	lane.mu.Lock()
	if waiter.admitted {
		// A slot arrived as the wait ended. It is ours.
		lane.mu.Unlock()
		return g.ticket(class), dbAdmissionVerdict{Admitted: true, Waited: time.Since(start), QueueDepth: depth}
	}
	for i, w := range lane.queue {
		if w == waiter {
			lane.queue = append(lane.queue[:i], lane.queue[i+1:]...)
			break
		}
	}
	retry := drainRetryAfterSeconds(lane.drainLocked(len(lane.queue), limit))
	lane.mu.Unlock()

	reason := dbBackpressureReasonOccupancy
	if ctx.Err() != nil {
		reason = dbBackpressureReasonCanceled
	}
	return nil, dbAdmissionVerdict{
		Reason: reason, Waited: time.Since(start), QueueDepth: depth, RetryAfterSeconds: retry,
	}
}

func (g *dbAdmissionGate) ticket(class dbAdmissionClass) *dbAdmissionTicket {
	return &dbAdmissionTicket{gate: g, class: class, since: time.Now()}
}

// pump admits requests from the front of the line while the class has room.
func (g *dbAdmissionGate) pump(class dbAdmissionClass) {
	stats := g.stats()
	limit, bounded := g.capacity(class, stats)
	lane := &g.lanes[class]
	lane.mu.Lock()
	for len(lane.queue) > 0 && (!bounded || lane.admissibleLocked(limit, stats)) {
		waiter := lane.queue[0]
		lane.queue[0] = nil
		lane.queue = lane.queue[1:]
		waiter.admitted = true //nolint:nilaway // queue slots are cleared only after the waiter is taken out
		lane.inflight++
		close(waiter.granted)
	}
	waiting := len(lane.queue) > 0
	lane.mu.Unlock()
	if waiting {
		g.armRecheck(class)
	}
}

// armRecheck schedules one look at the line after dbAdmissionRecheckInterval.
// It ends by itself when the line is empty, so an idle gate has no timer.
func (g *dbAdmissionGate) armRecheck(class dbAdmissionClass) {
	lane := &g.lanes[class]
	lane.mu.Lock()
	if lane.recheck {
		lane.mu.Unlock()
		return
	}
	lane.recheck = true
	lane.mu.Unlock()
	time.AfterFunc(dbAdmissionRecheckInterval, func() {
		lane.mu.Lock()
		lane.recheck = false
		lane.mu.Unlock()
		g.pump(class)
	})
}

// dbAdmissionWriter gives the slot back when the response starts, so a stream
// or an upgraded connection does not hold one for its lifetime.
type dbAdmissionWriter struct {
	http.ResponseWriter

	slot *dbSlot
}

func (w *dbAdmissionWriter) WriteHeader(code int) {
	w.slot.leave()
	w.ResponseWriter.WriteHeader(code)
}

func (w *dbAdmissionWriter) Write(b []byte) (int, error) {
	w.slot.leave()
	return w.ResponseWriter.Write(b)
}

func (w *dbAdmissionWriter) Flush() {
	w.slot.leave()
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *dbAdmissionWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.slot.leave()
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("response writer does not support hijacking")
}

// releaseDBAdmission gives the slot of a request back before its response starts, for one that is about to
// wait for something other than the database. What the request does afterwards runs without a slot.
func releaseDBAdmission(w http.ResponseWriter) {
	for w != nil {
		if admitted, ok := w.(*dbAdmissionWriter); ok {
			admitted.slot.leave()
			return
		}
		wrapped, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		w = wrapped.Unwrap()
	}
}

// Unwrap lets http.ResponseController reach the writer underneath.
func (w *dbAdmissionWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
