package grpc

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/domain"
)

const (
	defaultMaxWorkerStreamsPerProject = 1000
	defaultMaxWorkerStreamsPerAPIKey  = 100
)

var (
	ErrWorkerStreamQuotaExceeded = errors.New("worker stream quota exceeded")
	ErrNoWorkerForQueue          = errors.New("no worker available for queue")
)

// ConnectedWorker holds in-memory state for a single connected worker stream.
type ConnectedWorker struct {
	WorkerID       string
	ProjectID      string
	EnvironmentID  string
	APIKeyID       string // ID of the API key that authenticated this stream
	Name           string
	Hostname       string
	SDKVersion     string
	SDKLanguage    string
	Queues         []string
	SlotsTotal     int32
	SlotsAvailable int32
	Status         string                         // active | draining
	SendCh         chan<- *workerv1.ServerMessage // populated by stream goroutine on Register
	// revokeCh is closed by the registry when the authenticating API key is
	// revoked or when a same-id reconnect supersedes this entry. The stream
	// goroutine selects on this channel to close itself immediately.
	revokeCh chan struct{}
	// revokeOnce guards the close(revokeCh). Both Register's same-key reconnect
	// path and CloseByAPIKey can race to close the channel — without this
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
	// live is what the stream still has to record about its liveness.
	live *streamLiveness
	// runs are the runs the worker may publish log lines for. A reconnect under
	// the same worker ID takes them over.
	runs *streamRuns
}

// ConnectionRegistry is an in-memory store of all active worker streams on
// this replica. It is the authoritative source for slot accounting.
// Workers are keyed by project ID + worker ID so tenants can choose stable
// worker IDs without a different project squatting on the same name.
type ConnectionRegistry struct {
	mu       sync.RWMutex
	workers  map[string]*ConnectedWorker   // keyed by project_id + worker_id
	byAPIKey map[string][]*ConnectedWorker // keyed by api_key_id
	// byQueue holds the workers that serve each queue of a project, so a
	// dispatch looks only at them.
	byQueue map[projectQueue]map[*ConnectedWorker]struct{}
	// ready holds, for each queue of a project, the active workers that have a free slot,
	// grouped by how many are free, so a dispatch takes the least loaded one without reading
	// every stream of the project.
	ready   map[projectQueue]*readyWorkers
	byToken map[uint64]*ConnectedWorker // keyed by registration token
	// projectStreams counts the registered streams of each project.
	projectStreams       map[string]int
	pendingByProject     map[string]int
	pendingByAPIKey      map[string]int
	maxStreamsPerProject int
	maxStreamsPerAPIKey  int
	// nextToken issues monotonically increasing registration tokens. Any value
	// > 0 is valid; a zero token signals "unassigned" and is rejected on
	// Deregister to keep test fixtures and accidental zero-valued callers from
	// silently evicting live entries.
	nextToken atomic.Uint64
}

type projectQueue struct {
	projectID string
	queue     string
}

// NewConnectionRegistry creates an empty ConnectionRegistry.
func NewConnectionRegistry() *ConnectionRegistry {
	return &ConnectionRegistry{
		workers:              make(map[string]*ConnectedWorker),
		byAPIKey:             make(map[string][]*ConnectedWorker),
		byQueue:              make(map[projectQueue]map[*ConnectedWorker]struct{}),
		ready:                make(map[projectQueue]*readyWorkers),
		byToken:              make(map[uint64]*ConnectedWorker),
		projectStreams:       make(map[string]int),
		pendingByProject:     make(map[string]int),
		pendingByAPIKey:      make(map[string]int),
		maxStreamsPerProject: defaultMaxWorkerStreamsPerProject,
		maxStreamsPerAPIKey:  defaultMaxWorkerStreamsPerAPIKey,
	}
}

func workerRegistryKey(projectID, workerID string) string {
	return projectID + "\x00" + workerID
}

func (r *ConnectionRegistry) ReservePendingStream(projectID, apiKeyID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.projectStreamQuotaReachedLocked(projectID, r.pendingByProject[projectID]) {
		return fmt.Errorf("%w: project %s has reached %d active streams", ErrWorkerStreamQuotaExceeded, projectID, r.maxStreamsPerProject)
	}
	if r.apiKeyStreamQuotaReachedLocked(apiKeyID, r.pendingByAPIKey[apiKeyID]) {
		return fmt.Errorf("%w: api key %s has reached %d active streams", ErrWorkerStreamQuotaExceeded, apiKeyID, r.maxStreamsPerAPIKey)
	}
	r.pendingByProject[projectID]++
	if apiKeyID != "" {
		r.pendingByAPIKey[apiKeyID]++
	}
	return nil
}

func (r *ConnectionRegistry) ReleasePendingStream(projectID, apiKeyID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pendingByProject[projectID] > 1 {
		r.pendingByProject[projectID]--
	} else {
		delete(r.pendingByProject, projectID)
	}
	if apiKeyID != "" {
		if r.pendingByAPIKey[apiKeyID] > 1 {
			r.pendingByAPIKey[apiKeyID]--
		} else {
			delete(r.pendingByAPIKey, apiKeyID)
		}
	}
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
// that token back to Deregister.
func (r *ConnectionRegistry) Register(w *ConnectedWorker) error {
	if w.revokeOnce == nil {
		w.revokeOnce = &sync.Once{}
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
	if w.live == nil {
		w.live = newStreamLiveness("", w.Status, time.Now())
	}
	w.lastMessageAt.Store(time.Now().UnixNano())
	r.mu.Lock()
	defer r.mu.Unlock()
	key := workerRegistryKey(w.ProjectID, w.WorkerID)
	if existing, ok := r.workers[key]; ok {
		if existing.APIKeyID != w.APIKeyID {
			return fmt.Errorf("worker_id %q already registered in project %q under a different api key", w.WorkerID, w.ProjectID)
		}
		// Same key reconnecting: signal the stale stream to exit, then evict
		// it. The once guards against a concurrent CloseByAPIKey racing to
		// close the same channel.
		if existing.revokeCh != nil {
			existing.revokeOnce.Do(func() { close(existing.revokeCh) })
		}
		if existing != w {
			existing.handoff.replace()
			w.runs = existing.runs
		}
		r.removeLocked(existing)
	}
	if r.projectStreamQuotaReachedLocked(w.ProjectID, 0) {
		return fmt.Errorf("%w: project %s has reached %d active streams", ErrWorkerStreamQuotaExceeded, w.ProjectID, r.maxStreamsPerProject)
	}
	if r.apiKeyStreamQuotaReachedLocked(w.APIKeyID, 0) {
		return fmt.Errorf("%w: api key %s has reached %d active streams", ErrWorkerStreamQuotaExceeded, w.APIKeyID, r.maxStreamsPerAPIKey)
	}
	if w.runs == nil {
		w.runs = &streamRuns{}
	}
	w.regToken = r.nextToken.Add(1)
	r.addLocked(key, w)
	return nil
}

// addLocked puts a registration into the registry and its indexes. Caller holds
// r.mu.
func (r *ConnectionRegistry) addLocked(key string, w *ConnectedWorker) {
	r.workers[key] = w
	r.byToken[w.regToken] = w
	r.projectStreams[w.ProjectID]++
	if w.APIKeyID != "" {
		r.byAPIKey[w.APIKeyID] = append(r.byAPIKey[w.APIKeyID], w)
	}
	for _, queue := range w.Queues {
		pq := projectQueue{projectID: w.ProjectID, queue: queue}
		if r.byQueue[pq] == nil {
			r.byQueue[pq] = make(map[*ConnectedWorker]struct{})
		}
		r.byQueue[pq][w] = struct{}{}
	}
	r.addReadyLocked(w)
}

// removeLocked takes a registration out of the registry and its indexes. Caller
// holds r.mu.
func (r *ConnectionRegistry) removeLocked(w *ConnectedWorker) {
	r.removeReadyLocked(w)
	delete(r.workers, workerRegistryKey(w.ProjectID, w.WorkerID))
	delete(r.byToken, w.regToken)
	if r.projectStreams[w.ProjectID]--; r.projectStreams[w.ProjectID] <= 0 {
		delete(r.projectStreams, w.ProjectID)
	}
	if w.APIKeyID != "" {
		list := slices.DeleteFunc(r.byAPIKey[w.APIKeyID], func(entry *ConnectedWorker) bool { return entry == w })
		if len(list) == 0 {
			delete(r.byAPIKey, w.APIKeyID)
		} else {
			r.byAPIKey[w.APIKeyID] = list
		}
	}
	for _, queue := range w.Queues {
		pq := projectQueue{projectID: w.ProjectID, queue: queue}
		delete(r.byQueue[pq], w)
		if len(r.byQueue[pq]) == 0 {
			delete(r.byQueue, pq)
		}
	}
}

func (r *ConnectionRegistry) projectStreamQuotaReachedLocked(projectID string, pending int) bool {
	return r.maxStreamsPerProject > 0 && r.projectStreams[projectID]+pending >= r.maxStreamsPerProject
}

func (r *ConnectionRegistry) apiKeyStreamQuotaReachedLocked(apiKeyID string, pending int) bool {
	return apiKeyID != "" && r.maxStreamsPerAPIKey > 0 && len(r.byAPIKey[apiKeyID])+pending >= r.maxStreamsPerAPIKey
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
// path: the subscriber in stream.go reacts to the Redis pub/sub signal and calls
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

// abortRegistration is AbortStream for one registration: a stream that has
// since reconnected is left alone.
func (r *ConnectionRegistry) abortRegistration(projectID, workerID string, token uint64, err error) {
	r.mu.RLock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	current := ok && w.regToken == token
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

// MarkDraining transitions a worker to draining status.
func (r *ConnectionRegistry) MarkDraining(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.WorkerID == workerID {
			r.changeLocked(w, func() { w.Status = "draining" })
		}
	}
}

// PickWorkerForQueue returns the least-loaded active worker for the given
// queue that belongs to the given project, or (nil, false) if none found.
//
// NOTE: callers that intend to dispatch a task should use
// ReserveWorkerForQueue instead, which combines pick + decrement under a
// single critical section. PickWorkerForQueue is retained for read-only
// inspection (tests, metrics, debugging). The returned pointer aliases a
// live registry entry — do not mutate it and do not retain it across calls.
func (r *ConnectionRegistry) PickWorkerForQueue(projectID, queue string) (*ConnectedWorker, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	best := r.pickLocked(projectID, queue, "")
	if best == nil {
		return nil, false
	}
	return best, true
}

// ReserveWorkerForQueue atomically picks the least-loaded active worker for
// the queue and decrements its available slots in a single critical section.
// This eliminates the TOCTOU race where N concurrent dispatchers each see
// the same SlotsAvailable, all "win" the pick, and oversubscribe a worker
// that only had one slot.
//
// Returns the worker's ID and SendCh so callers can route a task message
// without keeping a pointer to the registry entry. The SendCh is the same
// channel used by the stream goroutine; the caller must select on
// ctx.Done() when sending so it gives up if the worker disconnects (the
// stream's send loop exits on ctx.Done(), so receiving stops). On any
// failure to actually deliver the work, the caller must call
// IncrementProjectSlots(projectID, workerID) to release the reservation.
func (r *ConnectionRegistry) ReserveWorkerForQueue(projectID, queue, environmentID string) (workerID string, sendCh chan<- *workerv1.ServerMessage, ok bool) {
	reserved, ok := r.reserveStreamForQueue(projectID, queue, environmentID)
	return reserved.workerID, reserved.sendCh, ok
}

// reservedStream is one slot reserved on one worker stream.
type reservedStream struct {
	workerID string
	sendCh   chan<- *workerv1.ServerMessage
	handoff  *streamHandoff
	runs     *streamRuns
}

// reserveStreamForQueue is ReserveWorkerForQueue that also returns what the
// dispatcher keeps on the reserved stream.
func (r *ConnectionRegistry) reserveStreamForQueue(projectID, queue, environmentID string) (reservedStream, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	best := r.pickLocked(projectID, queue, environmentID)
	if best == nil {
		return reservedStream{}, false
	}
	r.changeLocked(best, func() { best.SlotsAvailable-- })
	return reservedStream{workerID: best.WorkerID, sendCh: best.SendCh, handoff: best.handoff, runs: best.runs}, true
}

// pickLocked returns the least-loaded active worker for the queue, or nil if
// none qualify. Caller must hold r.mu (read or write).
func (r *ConnectionRegistry) pickLocked(projectID, queue, environmentID string) *ConnectedWorker {
	index := r.ready[projectQueue{projectID: projectID, queue: queue}]
	if index == nil {
		return nil
	}
	return index.leastLoaded(environmentID)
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
	if w.Status != "active" || w.SlotsAvailable <= 0 {
		return 0
	}
	return int(w.SlotsAvailable)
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

// leastLoaded returns a worker with the most free slots that serves the environment, or nil.
// Workers with equally many free slots come back in no fixed order, which spreads the load.
func (x *readyWorkers) leastLoaded(environmentID string) *ConnectedWorker {
	for free := x.top; free > 0; free-- {
		for w := range x.byFree[free] {
			if w.EnvironmentID == "" || w.EnvironmentID == environmentID {
				return w
			}
		}
	}
	return nil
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
// ready index in step with it. Caller holds r.mu for writing.
func (r *ConnectionRegistry) changeLocked(w *ConnectedWorker, change func()) {
	r.removeReadyLocked(w)
	change()
	r.addReadyLocked(w)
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

// IncrementSlots preserves the historical test helper behavior for callers
// that only have a worker ID. Production dispatch paths should use
// IncrementProjectSlots.
func (r *ConnectionRegistry) IncrementSlots(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.WorkerID == workerID && w.SlotsAvailable < w.SlotsTotal {
			r.changeLocked(w, func() { w.SlotsAvailable++ })
			return
		}
	}
}

// DecrementProjectSlots decreases a worker's available slots by one.
func (r *ConnectionRegistry) DecrementProjectSlots(projectID, workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w, ok := r.workers[workerRegistryKey(projectID, workerID)]; ok && w.SlotsAvailable > 0 {
		r.changeLocked(w, func() { w.SlotsAvailable-- })
	}
}

// DecrementSlots preserves the historical test helper behavior for callers
// that only have a worker ID.
func (r *ConnectionRegistry) DecrementSlots(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.WorkerID == workerID && w.SlotsAvailable > 0 {
			r.changeLocked(w, func() { w.SlotsAvailable-- })
			return
		}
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

// SnapshotQueues returns the deduplicated set of queue names across all active
// workers on this replica. Used by the dequeue tick to filter worker-mode runs.
func (r *ConnectionRegistry) SnapshotQueues() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	seen := make(map[string]struct{})
	for _, w := range r.workers {
		if w.Status != "active" {
			continue
		}
		for _, q := range w.Queues {
			seen[q] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for q := range seen {
		out = append(out, q)
	}
	return out
}

// SnapshotWorkerQueues returns the deduplicated set of queue/environment
// scopes across active workers that have at least one available slot on this
// replica. Empty EnvironmentID means a project-wide worker can accept runs
// from any environment in the same project.
func (r *ConnectionRegistry) SnapshotWorkerQueues() []domain.WorkerQueueRef {
	return r.SnapshotWorkerQueueAvailability().Queues
}

// SnapshotWorkerQueueAvailability returns the deduplicated queue/environment
// scopes for workers that can accept at least one more task on this replica,
// plus the total number of available slots across those workers.
func (r *ConnectionRegistry) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	r.mu.RLock()
	defer r.mu.RUnlock()

	seen := make(map[domain.WorkerQueueRef]struct{})
	slotsAvailable := 0
	for _, w := range r.workers {
		if w.Status != "active" || w.SlotsAvailable <= 0 {
			continue
		}
		slotsAvailable += int(w.SlotsAvailable)
		for _, q := range w.Queues {
			seen[domain.WorkerQueueRef{
				ProjectID:     w.ProjectID,
				QueueName:     q,
				EnvironmentID: w.EnvironmentID,
			}] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return domain.WorkerQueueAvailability{}
	}
	out := make([]domain.WorkerQueueRef, 0, len(seen))
	for ref := range seen {
		out = append(out, ref)
	}
	return domain.WorkerQueueAvailability{
		Queues:         out,
		SlotsAvailable: slotsAvailable,
	}
}
