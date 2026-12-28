package workers

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// ErrNoWorkerForQueue is returned when no connected worker serves a queue.
var ErrNoWorkerForQueue = errors.New("no worker available for queue")

// ConnectedWorker holds in-memory state for a single connected worker stream.
type ConnectedWorker struct {
	WorkerID      string
	ProjectID     string
	EnvironmentID string
	APIKeyID      string // ID of the API key that authenticated this stream
	// ReadsSignedCalls is true for a worker that checks the signature of its workflow calls.
	ReadsSignedCalls bool
	Name             string
	Hostname         string
	SDKVersion       string
	SDKLanguage      string
	// ProtocolVersion is the worker protocol version the worker stated.
	ProtocolVersion string
	Queues          []string
	// JobSlugs are the jobs the worker said it runs. With none it takes every job of its queues, and with noJob
	// alone it takes no job.
	JobSlugs []string
	// CodeVersion is the build the worker runs, and Workflows the slugs of it that it may be called
	// for: those its registration listed and Strait accepted. Neither changes after Register.
	CodeVersion string
	Workflows   map[string]struct{}
	// SlotsTotal is what the registration said, and then what the last credits of the worker said.
	SlotsTotal int32
	// SlotsAvailable is SlotsTotal without the slots that calls hold. It is below zero while a worker that
	// lowered its credits still runs more calls than that.
	SlotsAvailable int32
	Status         string                         // active | draining
	SendCh         chan<- *workerv1.ServerMessage // populated by stream goroutine on Register
	// revokeCh is closed by the registry when the authenticating API key is
	// revoked or when a same-id reconnect supersedes this entry. The stream
	// goroutine selects on this channel to close itself immediately.
	revokeCh chan struct{}
	// revokeOnce guards the close(revokeCh). Both Register's same-key reconnect
	// path and CloseByAPIKey can race to close the channel; without this
	// once, the second closer panics with "close of closed channel". The
	// previous select-default-close pattern was insufficient: between the
	// select branch and the close, a concurrent closer can pass the same
	// select and double-close.
	//
	// Pointer-typed so the surrounding struct stays copyable (Snapshot copies
	// ConnectedWorker by value); sync.Once carries a noCopy guard.
	revokeOnce *sync.Once
	// abortCh is closed by AbortStream to end this stream with abortErr. It is
	// separate from revokeCh so a gateway-side abort is not reported as a key
	// revocation.
	abortCh   chan struct{}
	abortOnce *sync.Once
	abortErr  error
	// lastMessageAt is the unix-nanosecond time of the last message the worker
	// sent on this stream. A pointer so Snapshot can copy the struct.
	lastMessageAt *atomic.Int64
	// regToken is the per-registration token assigned by the registry. It is
	// passed back to Deregister so a stale stream goroutine's deferred cleanup
	// cannot evict a live replacement that registered under the same WorkerID
	// after a reconnect race.
	regToken uint64
	// handoff tracks what this stream has sent. A reconnect under the same
	// worker ID marks it replaced.
	handoff *streamHandoff
	// registration names this registration in the worker's row. earlier are those of the streams this one
	// replaced, newest first. The row may name any of them: a write whose answer was lost may be stored,
	// and one of an older stream may come late.
	registration string
	earlier      []string
	// rowNamed is true once the row is known to name one of them. The registry's lock guards it.
	rowNamed bool
	// ended is true once the stream is over and its end is being written. It takes no task from then on,
	// and a reconnect replaces it like any other. The registry's lock guards it.
	ended bool
	// token is the connection token of this stream. A worker registered without a
	// stream has none.
	token *streamToken
	// live is what the stream still has to record about its liveness.
	live *streamLiveness
	// runs are the runs the worker may publish log lines for. A reconnect under
	// the same worker ID takes them over.
	runs *streamRuns
	// announced is true once the audit log is told that the worker connected. A reconnect under the
	// same worker ID shares it, so the stream that is refused in place of an announced one still says
	// that the worker is gone, and one that was never announced says nothing.
	announced *atomic.Bool

	// The rest is for a gateway, which is told by a task row and not by a waiting dispatch when a
	// slot is free again. It belongs to the registry, under its lock.

	// tasks maps each open task that holds a slot of this stream to its run.
	tasks map[string]string
	// carried is how many slots the worker said were taken when it registered, without those of
	// tasks. Their calls came over an earlier stream, so only their answers give them back. The row of
	// the worker holds the number too, or engines would offer it calls for these slots.
	carried int32
	// reported are the calls the worker named as running when it registered, each of which holds one of
	// the carried slots. The end of a dispatch, the settlement of the registration and an answer may each
	// end one call, and an answer may be to a call of an earlier stream that the worker did not name.
	reported map[string]struct{}
	// canceled are tasks whose slot a cancel gave back while carried was not zero, so that a late
	// answer to one is not taken for the end of a carried call.
	canceled map[string]struct{}
	// held is how many more slots the last heartbeat said are taken than the server knows of: calls that were
	// canceled or ran out of time, whose code went on. They get no call. The count of the slots above leaves them
	// out, because no answer gives them back: a later heartbeat does.
	held int32
	// countsSlots is true once a heartbeat of the stream named a free slot or had the sent_at of protocol 1.0.
	// Before that a 0 may be a field that an older worker does not set.
	countsSlots bool
	// unsent are the tasks queued on the stream this one replaced, which that stream never sent.
	unsent []string
	// takenOver is true once the tasks of earlier streams are settled, so tasks is complete.
	takenOver bool

	// toldDraining is true once the notice that the server shuts down is queued. The registry's lock
	// guards it.
	toldDraining bool
	// ending ends the stream of a server that shuts down.
	ending *streamFinish
	// confirm has a value while the worker waits for the confirmation that it gets no new call.
	confirm chan struct{}
}

// ConnectionRegistry is an in-memory store of all active worker streams on
// this replica. It is the authoritative source for slot accounting.
// Workers are keyed by project ID + worker ID so tenants can choose stable
// worker IDs without a different project squatting on the same name.
type ConnectionRegistry struct {
	mu       sync.RWMutex
	workers  map[string]*ConnectedWorker   // keyed by project_id + worker_id
	byAPIKey map[string][]*ConnectedWorker // keyed by api_key_id
	// ready holds, for each queue of a project, the active workers that have a free slot,
	// grouped by how many are free, so a dispatch takes the least loaded one without reading
	// every stream of the project.
	ready map[projectQueue]*readyWorkers
	// open is the sum of ready that a poll reads.
	open    openQueues
	byToken map[uint64]*ConnectedWorker // keyed by registration token
	// nextToken issues monotonically increasing registration tokens. Any value
	// > 0 is valid; a zero token signals "unassigned" and is rejected on
	// Deregister to keep test fixtures and accidental zero-valued callers from
	// silently evicting live entries.
	nextToken atomic.Uint64

	// draining is closed under mu once the process shuts down. No worker registers after it.
	draining chan struct{}
	// registering is read locked by a registration from its entry here to the write of the worker's
	// row, and locked by a drain to wait for those.
	registering sync.RWMutex

	// turns holds the turn of each worker whose row is being written by a registration or by the end of a
	// stream, or is waited for.
	turns map[string]*workerTurn
}

// workerTurn is the lock of takeTurn for one worker. users counts its holder and its waiters.
type workerTurn struct {
	sync.Mutex

	users int
}

type projectQueue struct {
	projectID string
	queue     string
}

// NewConnectionRegistry creates an empty ConnectionRegistry.
func NewConnectionRegistry() *ConnectionRegistry {
	return &ConnectionRegistry{
		workers:  make(map[string]*ConnectedWorker),
		byAPIKey: make(map[string][]*ConnectedWorker),
		ready:    make(map[projectQueue]*readyWorkers),
		open:     newOpenQueues(),
		byToken:  make(map[uint64]*ConnectedWorker),
		draining: make(chan struct{}),
		turns:    make(map[string]*workerTurn),
	}
}

func workerRegistryKey(projectID, workerID string) string {
	return projectID + "\x00" + workerID
}

// Register adds or replaces a worker entry and indexes it by API key.
// If a worker with the same ID already exists under a different API key,
// the registration is rejected to prevent session hijacking via worker-id
// guessing.
//
// Same-key reconnect: the existing entry's revokeCh is closed (so the stale
// stream goroutine wakes up and exits) and a fresh registration token is
// assigned to the new entry. The old goroutine's deferred Deregister will
// no-op because its token no longer matches.
//
// Register populates w.regToken with the assigned token; callers must pass
// that token back to Deregister. In a process that shuts down it returns
// errGatewayDraining.
func (r *ConnectionRegistry) Register(w *ConnectedWorker) error {
	w.fillDefaults()
	w.lastMessageAt.Store(time.Now().UnixNano())
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.isDraining() {
		return errGatewayDraining
	}
	key := workerRegistryKey(w.ProjectID, w.WorkerID)
	if existing, ok := r.workers[key]; ok {
		if err := checkWorkerReplacement(existing, w); err != nil {
			return err
		}
		inheritReplacedStream(w, existing)
		if existing.revokeCh != nil {
			existing.revokeOnce.Do(func() { close(existing.revokeCh) })
		}
		r.removeLocked(existing)
	}
	if w.runs == nil {
		w.runs = &streamRuns{}
	}
	w.tasks, w.canceled = map[string]string{}, map[string]struct{}{}
	w.carried = max(w.SlotsTotal-w.SlotsAvailable, 0)
	w.live.storedCarried, w.live.storedTotal = w.carried, w.SlotsTotal
	w.regToken = r.nextToken.Add(1)
	r.addLocked(key, w)
	return nil
}

func checkWorkerReplacement(existing, next *ConnectedWorker) error {
	// A stream that is over, and whose end is still being written, holds its id against no other key: a
	// worker changes its key after a rotation.
	if existing.APIKeyID != next.APIKeyID && !existing.ended {
		return fmt.Errorf("worker_id %q already registered in project %q under a different api key", next.WorkerID, next.ProjectID)
	}
	return nil
}

func inheritReplacedStream(w, existing *ConnectedWorker) {
	if existing == w {
		return
	}
	existing.handoff.replace()
	// Log ownership follows the key: a reconnect under the same key keeps the
	// runs this node dispatched, while a rotated key starts fresh so it cannot
	// inherit another credential's run ownership.
	if existing.APIKeyID == w.APIKeyID {
		w.runs = existing.runs
	}
	w.announced = existing.announced
	w.earlier, w.rowNamed = existing.names(), existing.rowNamed
	w.unsent = existing.unsentLocked()
}

// fillDefaults gives an entry the parts its caller left out.
func (w *ConnectedWorker) fillDefaults() {
	if w.revokeOnce == nil {
		w.revokeOnce = &sync.Once{}
	}
	if w.registration == "" {
		w.registration = uuid.NewString()
	}
	if w.abortOnce == nil {
		w.abortOnce = &sync.Once{}
	}
	if w.abortCh == nil {
		w.abortCh = make(chan struct{})
	}
	if w.lastMessageAt == nil {
		w.lastMessageAt = &atomic.Int64{}
	}
	if w.handoff == nil {
		w.handoff = newStreamHandoff()
	}
	if w.announced == nil {
		w.announced = &atomic.Bool{}
	}
	if w.live == nil {
		w.live = newStreamLiveness("", w.Status, time.Now())
	}
	if w.ending == nil {
		w.ending = newStreamFinish()
	}
	if w.confirm == nil {
		w.confirm = make(chan struct{}, 1)
	}
}

// Deregister removes a worker from the registry and its indexes, but only if
// the stored entry's token matches the supplied token.
// This prevents a stale stream's deferred cleanup from evicting a live
// replacement that registered after a reconnect race. A token of 0 is always
// rejected (Register never assigns 0), making accidental zero-token calls
// safe no-ops. It returns true only when this call removed the current live
// registration.
func (r *ConnectionRegistry) Deregister(workerID string, token uint64) bool {
	if token == 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.byToken[token]
	if !ok || w.WorkerID != workerID {
		return false
	}
	r.removeLocked(w)
	return true
}

// CloseByAPIKey signals all streams authenticated with the given API key to
// close by closing their revokeCh. This implements the cross-replica revocation
// path: the subscriber in stream_connect.go reacts to the Redis pub/sub signal and calls
// this method so every local stream for that key is closed immediately.
func (r *ConnectionRegistry) CloseByAPIKey(apiKeyID string) {
	r.mu.RLock()
	workers := make([]*ConnectedWorker, len(r.byAPIKey[apiKeyID]))
	copy(workers, r.byAPIKey[apiKeyID])
	r.mu.RUnlock()

	for _, w := range workers {
		w.revokeOnce.Do(func() { close(w.revokeCh) })
	}
}

// AbortStream ends the live stream of one worker with err. It returns false
// when the worker is not registered on this replica. The stream's send loop
// reads the reason through abortReason after abortCh closes.
func (r *ConnectionRegistry) AbortStream(projectID, workerID string, err error) bool {
	r.mu.Lock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok || w.abortCh == nil || w.abortOnce == nil {
		r.mu.Unlock()
		return false
	}
	if w.abortErr == nil {
		w.abortErr = err
	}
	r.mu.Unlock()
	w.abortOnce.Do(func() { close(w.abortCh) })
	return true
}

// AbortSilentStreams ends every stream whose worker has sent nothing since
// cutoff, and returns how many it ended. The stream's cleanup then marks the
// worker offline and requeues its open calls, which are lost attempts that
// retry with the same key.
func (r *ConnectionRegistry) AbortSilentStreams(cutoff time.Time) int {
	r.mu.RLock()
	silent := make([]*ConnectedWorker, 0)
	for _, w := range r.workers {
		if w.lastMessageAt == nil || w.lastMessageAt.Load() >= cutoff.UnixNano() {
			continue
		}
		select {
		case <-w.abortCh:
			// Already told to close; its cleanup has not run yet.
		default:
			silent = append(silent, w)
		}
	}
	r.mu.RUnlock()

	aborted := 0
	for _, w := range silent {
		if r.AbortStream(w.ProjectID, w.WorkerID, errWorkerHeartbeatTimeout) {
			aborted++
		}
	}
	return aborted
}

// touchMessage records that the worker just sent a message.
func (w *ConnectedWorker) touchMessage() {
	if w.lastMessageAt != nil {
		w.lastMessageAt.Store(time.Now().UnixNano())
	}
}

// abortReason is the error AbortStream recorded. Call it only after abortCh is
// closed.
func (w *ConnectedWorker) abortReason() error {
	if w.abortErr != nil {
		return w.abortErr
	}
	return errCancelUndeliverable
}

// reservedStream is one slot reserved on one worker stream.
type reservedStream struct {
	workerID string
	token    uint64
	sendCh   chan<- *workerv1.ServerMessage
	handoff  *streamHandoff
	runs     *streamRuns
	signing  callSigning
}

// readyWorkers is the workers of one project queue that are active and have a free slot.
// byFree[n] holds those with n slots free, and top is the highest n that holds any, so a pick
// starts at the least loaded workers instead of reading all of them. A worker's entry moves
// whenever its slots or status change; the registry does that under its lock, with changeLocked.
type readyWorkers struct {
	byFree []map[*ConnectedWorker]struct{}
	top    int
}

// readyFree is the bucket a worker belongs in, or 0 when it takes no dispatch.
func readyFree(w *ConnectedWorker) int {
	if w.ended || w.Status != wordActive {
		return 0
	}
	return int(max(w.SlotsAvailable-w.held, 0))
}

func (x *readyWorkers) add(w *ConnectedWorker) {
	free := readyFree(w)
	if free == 0 {
		return
	}
	for len(x.byFree) <= free {
		x.byFree = append(x.byFree, nil)
	}
	if x.byFree[free] == nil {
		x.byFree[free] = make(map[*ConnectedWorker]struct{})
	}
	x.byFree[free][w] = struct{}{}
	x.top = max(x.top, free)
}

func (x *readyWorkers) remove(w *ConnectedWorker) {
	free := readyFree(w)
	if free == 0 || free >= len(x.byFree) {
		return
	}
	delete(x.byFree[free], w)
	for x.top > 0 && len(x.byFree[x.top]) == 0 {
		x.top--
	}
}

func (x *readyWorkers) empty() bool { return x.top == 0 }

// leastLoaded returns a worker with the most free slots that serves the environment and takes the
// job. With none it returns nil and whether a worker of the environment with a free slot turned
// the job down. Workers with equally many free slots come back in no fixed order, which spreads
// the load.
func (x *readyWorkers) leastLoaded(environmentID, jobSlug string) (best *ConnectedWorker, jobRefused bool) {
	return x.leastLoadedFor(environmentID, Route{JobSlug: jobSlug})
}

// leastLoadedFor is leastLoaded for the job or the workflow of route.
func (x *readyWorkers) leastLoadedFor(environmentID string, route Route) (best *ConnectedWorker, jobRefused bool) {
	for free := x.top; free > 0; free-- {
		for w := range x.byFree[free] {
			if w.EnvironmentID != "" && w.EnvironmentID != environmentID {
				continue
			}
			if route.takesStream(w) {
				return w, false
			}
			jobRefused = true
		}
	}
	return nil, jobRefused
}

// IncrementProjectSlots increases a worker's available slots by one (called
// when a task completes or fails). Capped at SlotsTotal so a misbehaving
// worker cannot inflate its slot count and become preferred for every
// dispatch.
func (r *ConnectionRegistry) IncrementProjectSlots(projectID, workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w, ok := r.workers[workerRegistryKey(projectID, workerID)]; ok && w.SlotsAvailable < w.SlotsTotal {
		r.changeLocked(w, func() { w.SlotsAvailable++ })
	}
}

// Snapshot returns a copy of all connected workers for read-only iteration
// (e.g. DB sync loop, metrics).
func (r *ConnectionRegistry) Snapshot() []ConnectedWorker {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ConnectedWorker, 0, len(r.workers))
	for _, w := range r.workers {
		out = append(out, *w)
	}
	return out
}

// SnapshotWorkerQueueAvailability returns the deduplicated queue/environment
// scopes for workers that can accept at least one more task on this replica,
// plus the total number of available slots across those workers.
func (r *ConnectionRegistry) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.open.availability()
}

// takeTurn waits until nothing else registers the worker or ends a stream of it in this process, and keeps
// others waiting until done is called. So the end of a stream is written before the worker has a newer
// one here, or not at all, and it finds no call that a newer one was given.
func (r *ConnectionRegistry) takeTurn(projectID, workerID string) (done func()) {
	key := workerRegistryKey(projectID, workerID)
	r.mu.Lock()
	turn := r.turns[key]
	if turn == nil {
		turn = &workerTurn{}
		r.turns[key] = turn
	}
	turn.users++
	r.mu.Unlock()

	turn.Lock()
	return func() {
		turn.Unlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		turn.users--
		if turn.users == 0 {
			delete(r.turns, key)
		}
	}
}

// retire takes a stream that is over out of service and returns it, or nil when the worker has a newer one.
// It stays registered until its end is written, so a worker that connects meanwhile takes over its calls.
func (r *ConnectionRegistry) retire(token uint64) *ConnectedWorker {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.byToken[token]
	if w != nil {
		r.changeLocked(w, func() { w.ended = true })
	}
	return w
}

// stored records that the worker's row names the registration.
func (r *ConnectionRegistry) stored(token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w := r.byToken[token]; w != nil {
		w.rowNamed = true
	}
}

// keptRegistrations is how many registrations a stream remembers. A write of one that is older than that
// would have to wait through as many reconnects.
const keptRegistrations = 8

// names returns the registrations the worker's row may name for this stream, its own first. A worker that
// never registered has none.
func (w *ConnectedWorker) names() []string {
	if w.registration == "" {
		return nil
	}
	names := append([]string{w.registration}, w.earlier...)
	return names[:min(len(names), keptRegistrations)]
}

// snapshotOf returns a copy of a registered worker, whose slots and status change under the lock.
func (r *ConnectionRegistry) snapshotOf(w *ConnectedWorker) ConnectedWorker {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return *w
}

// addLocked puts a registration into the registry and its indexes. Caller holds
// r.mu.
func (r *ConnectionRegistry) addLocked(key string, w *ConnectedWorker) {
	r.workers[key] = w
	r.byToken[w.regToken] = w
	if w.APIKeyID != "" {
		r.byAPIKey[w.APIKeyID] = append(r.byAPIKey[w.APIKeyID], w)
	}
	r.addReadyLocked(w)
	r.open.moved(w, 0, readyFree(w))
}

// removeLocked takes a registration out of the registry and its indexes. Caller
// holds r.mu.
func (r *ConnectionRegistry) removeLocked(w *ConnectedWorker) {
	r.removeReadyLocked(w)
	r.open.moved(w, readyFree(w), 0)
	delete(r.workers, workerRegistryKey(w.ProjectID, w.WorkerID))
	delete(r.byToken, w.regToken)
	if w.APIKeyID != "" {
		list := slices.DeleteFunc(r.byAPIKey[w.APIKeyID], func(entry *ConnectedWorker) bool { return entry == w })
		if len(list) == 0 {
			delete(r.byAPIKey, w.APIKeyID)
		} else {
			r.byAPIKey[w.APIKeyID] = list
		}
	}
}

// abortRegistration is AbortStream for one registration: a stream that has
// since reconnected is left alone.
func (r *ConnectionRegistry) abortRegistration(projectID, workerID string, token uint64, err error) {
	r.mu.RLock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	current := ok && w.regToken == token //nolint:nilaway // guarded by ok from the lookup above
	r.mu.RUnlock()
	if current {
		r.AbortStream(projectID, workerID, err)
	}
}

// runsOf returns the runs of the worker's live registration, or nil when the
// worker is not registered on this replica.
func (r *ConnectionRegistry) runsOf(projectID, workerID string) *streamRuns {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if w, ok := r.workers[workerRegistryKey(projectID, workerID)]; ok {
		return w.runs
	}
	return nil
}

// recordHeartbeat notes in memory that the worker sent a heartbeat. The
// liveness flush writes it.
func (r *ConnectionRegistry) recordHeartbeat(projectID, workerID string, at time.Time) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if w, ok := r.workers[workerRegistryKey(projectID, workerID)]; ok {
		w.live.heartbeatAt.Store(at.UnixNano())
	}
}

// reserveStream atomically picks the least-loaded active worker that takes the job of the
// queue and takes one of its slots, in one critical section, so N concurrent
// dispatchers cannot all take the same last slot. The caller selects on
// ctx.Done() when it sends on sendCh, and on any failure to deliver the work
// calls giveBack to give the slot back. It returns ErrNoWorkerForQueue
// when no worker has a free slot, and ErrNoWorkerForJob when those that have one do
// not take the job.
func (r *ConnectionRegistry) reserveStream(projectID, queue, environmentID, jobSlug string) (reservedStream, error) {
	return r.reserveRoute(Route{
		ProjectID: projectID, EnvironmentID: environmentID, Queue: queue,
		JobSlug: jobSlug,
	})
}

// reserveRoute is reserveStream for the job or the workflow of route. A workflow call is reserved only on a
// worker that serves the workflow in the code version of the run; ErrNoWorkerForJob says the queue has room
// on workers that do not.
func (r *ConnectionRegistry) reserveRoute(route Route) (reservedStream, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	index := r.ready[projectQueue{projectID: route.ProjectID, queue: route.Queue}]
	if index == nil {
		return reservedStream{}, ErrNoWorkerForQueue
	}
	best, jobRefused := index.leastLoadedFor(route.EnvironmentID, route)
	if best == nil {
		if jobRefused {
			return reservedStream{}, ErrNoWorkerForJob
		}
		return reservedStream{}, ErrNoWorkerForQueue
	}
	r.changeLocked(best, func() { best.SlotsAvailable-- })
	return reservedStream{workerID: best.WorkerID, token: best.regToken, sendCh: best.SendCh, handoff: best.handoff, runs: best.runs, signing: signingOf(best)}, nil
}

func (r *ConnectionRegistry) addReadyLocked(w *ConnectedWorker) {
	for _, queue := range w.Queues {
		pq := projectQueue{projectID: w.ProjectID, queue: queue}
		if r.ready[pq] == nil {
			r.ready[pq] = &readyWorkers{}
		}
		r.ready[pq].add(w)
	}
}

func (r *ConnectionRegistry) removeReadyLocked(w *ConnectedWorker) {
	for _, queue := range w.Queues {
		pq := projectQueue{projectID: w.ProjectID, queue: queue}
		index := r.ready[pq]
		if index == nil {
			continue
		}
		index.remove(w)
		if index.empty() {
			delete(r.ready, pq)
		}
	}
}

// changeLocked applies a change to the slots or status of a registered worker and keeps the
// ready index and the open queues in step with it. Caller holds r.mu for writing.
func (r *ConnectionRegistry) changeLocked(w *ConnectedWorker, change func()) {
	before := readyFree(w)
	r.removeReadyLocked(w)
	change()
	r.addReadyLocked(w)
	r.open.moved(w, before, readyFree(w))
}
