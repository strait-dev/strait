package workers

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// livenessFlushInterval is how often a node records the liveness of its
	// streams. A heartbeat reaches the database at most this much later.
	livenessFlushInterval = 2 * time.Second
	// livenessFlushTimeout bounds the database write of one flush, and
	// livenessRenewTimeout its renewal call. A disconnect waits for a running
	// flush, so together they bound that wait.
	livenessFlushTimeout = 5 * time.Second
	livenessRenewTimeout = 2 * time.Second
)

type workerRegistrar interface {
	RegisterWorker(ctx context.Context, worker *domain.Worker) error
}

type livenessStore interface {
	FlushWorkerLiveness(ctx context.Context, gatewayID string, workers []store.WorkerLiveness) (written, moved []store.ActiveWorkerRef, err error)
	workerRegistrar
}

var _ livenessStore = (*store.Queries)(nil)

// streamLiveness is what one registered stream still has to record.
type streamLiveness struct {
	// heartbeatAt is the unix-nanosecond time of the last heartbeat, or of the
	// registration. The receive loop writes it and the flush reads it.
	heartbeatAt atomic.Int64
	// reservationID names the connection reservation of the stream. It is empty
	// without a ConnectionLimit and does not change after registration.
	reservationID string

	// The rest belongs to the flush, under workerLiveness.mu.
	storedHeartbeat int64
	storedSeenAt    time.Time
	storedStatus    string
	// storedCarried is what the row says of the slots that no open task takes. Register sets it, because the
	// registration writes the row.
	storedCarried int32
	// storedTotal is the total of slots in the row, which credits change.
	storedTotal int32
	renewedAt   time.Time
}

// newStreamLiveness starts from what registration records itself: the worker
// row, its first lease and the connection reservation.
func newStreamLiveness(reservationID, status string, now time.Time) *streamLiveness {
	s := &streamLiveness{
		reservationID:   reservationID,
		storedHeartbeat: now.UnixNano(),
		storedSeenAt:    now,
		storedStatus:    status,
		renewedAt:       now,
	}
	s.heartbeatAt.Store(now.UnixNano())
	return s
}

// workerLiveness records the liveness of every stream on this node: one database
// statement and one pipelined Redis call per interval, instead of one write per
// heartbeat and per worker.
//
// The stored lease counts from the heartbeat it records, not from the flush, so
// a lost node's workers are noticed no later than if each heartbeat had written
// its own lease. The database counts it on its own clock. See specs/workerliveness.
type workerLiveness struct {
	registry *ConnectionRegistry
	store    livenessStore
	limit    ConnectionLimit
	// lease is that of the worker's row, and slotLease that of its stream's place in the limits.
	lease, slotLease time.Duration
	// gatewayID is the name of this process as a gateway, empty when it delivers for no other.
	gatewayID string
	// seenEvery is how often last_seen_at is refreshed.
	seenEvery time.Duration

	// mu is held for a whole flush. Stream cleanup takes it after it
	// retires the stream, so no flush that read the stream can still write after.
	mu sync.Mutex
}

func newWorkerLiveness(registry *ConnectionRegistry, q livenessStore, limit ConnectionLimit, lease, seenEvery time.Duration) *workerLiveness {
	if seenEvery <= 0 {
		seenEvery = 10 * time.Second
	}
	return &workerLiveness{registry: registry, store: q, limit: limit, lease: lease, slotLease: streamSlotLease(lease), seenEvery: seenEvery}
}

// renewalsPerLease is how often a lease is renewed within its own length, so
// that one lost renewal does not lose it.
const renewalsPerLease = 3

// run flushes until ctx ends.
func (l *workerLiveness) run(ctx context.Context) {
	interval := livenessFlushInterval
	if third := l.slotLease / renewalsPerLease; third > 0 && third < interval {
		interval = third
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			wait := interval
			if lapse := l.flushSafely(ctx, time.Now()); !lapse.IsZero() {
				wait = min(wait, time.Until(lapse))
			}
			timer.Reset(wait)
		}
	}
}

// flushSafely is flush for the loop: a panic in one pass is logged and counted,
// and the next pass runs on schedule. The node's workers hold their leases by
// these passes, so one bad pass must not end them. flush releases its lock on the
// way out of a panic.
func (l *workerLiveness) flushSafely(ctx context.Context, now time.Time) (lapse time.Time) {
	defer func() {
		if r := recover(); r != nil {
			recordWorkerLivenessFlush(ctx, 0, fmt.Errorf("liveness flush panicked: %v", r))
			slog.ErrorContext(ctx, "grpc liveness: flush panicked", "panic", r, "stack", string(debug.Stack()))
			lapse = time.Time{}
		}
	}()
	return l.flush(ctx, now)
}

// quiesce returns once no flush is running. A caller that has retired or deregistered a
// stream knows no later write for it can follow.
func (l *workerLiveness) quiesce() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock() //nolint:gocritic // Taking the lock is the wait; there is nothing to do under it.
}

// excluding runs write while no flush runs. A flush that starts after it reads the registry again.
func (l *workerLiveness) excluding(write func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return write()
}

// flush renews the reservations that are due and records what changed since the
// last flush. now is the time the flush judges what is due against. It returns
// when the first reservation that could not be renewed runs out, or zero.
func (l *workerLiveness) flush(ctx context.Context, now time.Time) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()

	workers := l.registry.Snapshot()
	// Renewals go first, so a slow database does not use up a lease.
	lapse := l.renewConnections(ctx, workers, now)
	ctx, cancel := context.WithTimeout(ctx, livenessFlushTimeout)
	defer cancel()
	l.flushRows(ctx, workers, now)
	return lapse
}

type livenessWrite struct {
	worker    ConnectedWorker
	heartbeat int64
	seen      bool
}

func (l *workerLiveness) flushRows(ctx context.Context, workers []ConnectedWorker, now time.Time) {
	due := l.dueRows(workers, now)
	if len(due) == 0 {
		return
	}
	// One order for every flush, so concurrent statements cannot deadlock on
	// the rows of a worker that moved between nodes.
	slices.SortFunc(due, func(a, b livenessWrite) int {
		return cmp.Or(cmp.Compare(a.worker.ProjectID, b.worker.ProjectID), cmp.Compare(a.worker.WorkerID, b.worker.WorkerID))
	})
	l.writeRows(ctx, due, now)
}

// writeRows writes the rows in one statement. When the database refuses a value of one of them it
// writes each half on its own, down to the row that holds the value, so that no worker, and no other
// project, loses its lease to the row of another one.
func (l *workerLiveness) writeRows(ctx context.Context, due []livenessWrite, now time.Time) {
	rows := make([]store.WorkerLiveness, len(due))
	for i := range due {
		d := &due[i]
		var names []string
		if d.worker.rowNamed {
			names = d.worker.names()
		}
		rows[i] = store.WorkerLiveness{
			WorkerID:      d.worker.WorkerID,
			ProjectID:     d.worker.ProjectID,
			Status:        d.worker.Status,
			LeaseLeft:     l.lease - max(0, now.Sub(time.Unix(0, d.heartbeat))),
			Seen:          d.seen,
			SlotsTotal:    int(d.worker.SlotsTotal),
			SlotsCarried:  int(d.worker.slotsCarried()),
			APIKeyID:      d.worker.APIKeyID,
			Registrations: names,
		}
	}

	written, moved, err := l.store.FlushWorkerLiveness(ctx, l.gatewayID, rows)
	if err != nil {
		// Nothing is marked as stored, so the next flush writes it again.
		recordWorkerLivenessFlush(ctx, len(rows), err)
		if half := len(due) / 2; half > 0 && valueRefused(err) {
			l.writeRows(ctx, due[:half], now)
			l.writeRows(ctx, due[half:], now)
			return
		}
		slog.WarnContext(ctx, "grpc liveness: flush failed", "workers", len(rows),
			fieldWorkerID, due[0].worker.WorkerID, fieldProjectID, due[0].worker.ProjectID, fieldError, err)
		return
	}
	recordWorkerLivenessFlush(ctx, len(rows), nil)

	l.closeMoved(ctx, due, moved)
	l.markStored(ctx, due, written, moved, now)
}

// dueRows picks the workers whose stored row is out of date.
func (l *workerLiveness) dueRows(workers []ConnectedWorker, now time.Time) []livenessWrite {
	var due []livenessWrite
	for i := range workers {
		w := &workers[i]
		if w.ended {
			continue
		}
		heartbeat := w.live.heartbeatAt.Load()
		seen := now.Sub(w.live.storedSeenAt) >= l.seenEvery
		if heartbeat == w.live.storedHeartbeat && !seen && w.Status == w.live.storedStatus && w.slotsStored() {
			continue
		}
		due = append(due, livenessWrite{worker: *w, heartbeat: heartbeat, seen: seen})
	}
	return due
}

// slotsStored reports whether the row has the slots of the worker as they are.
func (w *ConnectedWorker) slotsStored() bool {
	return w.SlotsTotal == w.live.storedTotal && w.slotsCarried() == w.live.storedCarried
}

// closeMoved ends the streams of workers that have registered in another process since. A worker that
// still reads the old stream is one of two with one id, and learns it by this.
func (l *workerLiveness) closeMoved(ctx context.Context, due []livenessWrite, moved []store.ActiveWorkerRef) {
	for _, ref := range moved {
		i := slices.IndexFunc(due, func(d livenessWrite) bool {
			return d.worker.WorkerID == ref.WorkerID && d.worker.ProjectID == ref.ProjectID
		})
		if i < 0 {
			continue
		}
		slog.InfoContext(ctx, "grpc liveness: worker registered at another gateway; closing its stream here",
			fieldWorkerID, ref.WorkerID, fieldProjectID, ref.ProjectID)
		l.registry.abortRegistration(ref.ProjectID, ref.WorkerID, due[i].worker.regToken, errStreamReplaced)
	}
}

// markStored remembers what the store wrote and restores the rows it did not
// have.
func (l *workerLiveness) markStored(ctx context.Context, due []livenessWrite, written, moved []store.ActiveWorkerRef, now time.Time) {
	elsewhere := make(map[store.ActiveWorkerRef]struct{}, len(moved))
	for _, ref := range moved {
		elsewhere[ref] = struct{}{}
	}
	stored := make(map[store.ActiveWorkerRef]struct{}, len(written))
	for _, ref := range written {
		stored[ref] = struct{}{}
	}
	for i := range due {
		d := &due[i]
		ref := store.ActiveWorkerRef{WorkerID: d.worker.WorkerID, ProjectID: d.worker.ProjectID}
		if _, ok := elsewhere[ref]; ok {
			continue
		}
		if _, ok := stored[ref]; !ok {
			l.restoreRow(ctx, d.worker, now)
			continue
		}
		d.worker.live.storedHeartbeat = d.heartbeat
		d.worker.live.storedStatus = d.worker.Status
		d.worker.live.storedCarried, d.worker.live.storedTotal = d.worker.slotsCarried(), d.worker.SlotsTotal
		if d.seen {
			d.worker.live.storedSeenAt = now
		}
	}
}

// restoreRow writes the row of a connected worker that has none, because its
// registration write failed or the row was deleted. The next flush records its
// lease.
func (l *workerLiveness) restoreRow(ctx context.Context, w ConnectedWorker, now time.Time) {
	if err := l.store.RegisterWorker(ctx, workerRow(w, l.gatewayID)); err != nil {
		slog.WarnContext(ctx, "grpc liveness: restore worker row failed",
			fieldWorkerID, w.WorkerID, fieldProjectID, w.ProjectID, fieldError, err)
		return
	}
	l.registry.stored(w.regToken)
	w.live.storedSeenAt = now
	w.live.storedHeartbeat = 0
}

// renewConnections extends the connection reservations that have used a third
// of their lease. A failed renewal is tried again at the next flush, and the
// stream is closed only when one still fails after the lease has run out, so a
// store that is briefly away costs no worker its stream (specs/connlease). It
// returns when the first reservation still waiting for a renewal runs out.
func (l *workerLiveness) renewConnections(ctx context.Context, workers []ConnectedWorker, now time.Time) time.Time {
	if l.limit == nil {
		return time.Time{}
	}
	due, refs := l.dueRenewals(workers, now)
	if len(refs) == 0 {
		return time.Time{}
	}
	renewCtx, cancel := context.WithTimeout(ctx, min(l.slotLease/renewalsPerLease, livenessRenewTimeout))
	defer cancel()
	errs := l.limit.RenewConnections(renewCtx, refs, l.slotLease)

	return l.settleRenewals(ctx, due, errs, now)
}

// dueRenewals picks the live streams whose reservation needs a renewal.
func (l *workerLiveness) dueRenewals(workers []ConnectedWorker, now time.Time) ([]ConnectedWorker, []domain.WorkerConnectionRef) {
	var due []ConnectedWorker
	var refs []domain.WorkerConnectionRef
	for i := range workers {
		w := &workers[i]
		if w.live.reservationID == "" || now.Sub(w.live.renewedAt) < l.slotLease/renewalsPerLease {
			continue
		}
		select {
		case <-w.abortCh:
			continue
		default:
		}
		due = append(due, *w)
		refs = append(refs, domain.WorkerConnectionRef{ProjectID: w.ProjectID, APIKeyID: w.APIKeyID, ReservationID: w.live.reservationID})
	}
	return due, refs
}

// settleRenewals records each renewal's outcome and closes the streams whose
// lease ran out. It returns when the first failed reservation runs out.
func (l *workerLiveness) settleRenewals(ctx context.Context, due []ConnectedWorker, errs []error, now time.Time) time.Time {
	var lapse time.Time
	tolerated, toleratedErr := 0, error(nil)
	for i := range due {
		w := &due[i]
		switch {
		case i >= len(errs) || errs[i] == nil:
			w.live.renewedAt = now
		case ctx.Err() != nil:
			// The node is stopping; that says nothing about the lease.
		case now.Sub(w.live.renewedAt) < l.slotLease:
			recordWorkerConnectionRenewalFailure(ctx, "tolerated")
			tolerated, toleratedErr = tolerated+1, errs[i]
			if ends := w.live.renewedAt.Add(l.slotLease); lapse.IsZero() || ends.Before(lapse) {
				lapse = ends
			}
		default:
			recordWorkerConnectionRenewalFailure(ctx, "lease_ended")
			slog.WarnContext(ctx, "grpc worker connection reservation ran out; closing stream",
				fieldWorkerID, w.WorkerID,
				fieldProjectID, w.ProjectID,
				fieldError, errs[i],
			)
			l.registry.abortRegistration(w.ProjectID, w.WorkerID, w.regToken, errWorkerConnectionRenewalFailed)
		}
	}
	if tolerated > 0 {
		slog.WarnContext(ctx, "grpc worker connection reservation renewal failed; retrying while the lease runs",
			"streams", tolerated, fieldError, toleratedErr)
	}
	return lapse
}

// workerRow is the workers table row of a worker connected to the gateway called gatewayID.
func workerRow(w ConnectedWorker, gatewayID string) *domain.Worker {
	queueName := ""
	if len(w.Queues) > 0 {
		queueName = w.Queues[0]
	}
	return &domain.Worker{
		ID:              w.WorkerID,
		ProjectID:       w.ProjectID,
		EnvironmentID:   w.EnvironmentID,
		QueueName:       queueName,
		Hostname:        w.Hostname,
		Version:         w.SDKVersion,
		ProtocolVersion: w.ProtocolVersion,
		Queues:          slices.Clone(w.Queues),
		JobSlugs:        slices.Clone(w.JobSlugs),
		SlotsTotal:      int(w.SlotsTotal),
		SlotsCarried:    int(w.slotsCarried()),
		Status:          domain.WorkerStatus(w.Status),
		GatewayID:       gatewayID,
		RegistrationID:  w.registration,
		APIKeyID:        w.APIKeyID,
		CodeVersion:     w.CodeVersion,
		WorkflowSlugs:   servedWorkflows(w.Workflows),
	}
}

// servedWorkflows lists the workflows a worker serves, in order, for its row.
func servedWorkflows(served map[string]struct{}) []string {
	if len(served) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(served))
}
