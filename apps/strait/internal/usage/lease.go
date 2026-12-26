package usage

// A node leases a slice of what a limit has left and counts runs against it without the
// meter's advisory lock or its daily row. specs/usagelease models the protocol: the limit
// is never exceeded, every committed run is counted once, and a slice nobody uses never
// refuses a run that fits.
//
// The slice is spent from memory and, in the caller's transaction, from the lease's rows,
// so a rollback or a crash counts nothing and loses nothing. Postgres decides everything
// a lease cannot: a node with no slice, an amount larger than its slice, and the last
// stretch of a limit, which is never leased.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// A node takes at most one eighth of what is left, so slices shrink as a limit nears.
	leaseShare = 8
	// A slice is capped so a large limit is not stranded on one node.
	leaseMaxSlice = 1024
	// The last stretch of a limit is one percent of it, between these bounds: every limit
	// of 64 or less is decided call by call as before, and a very large limit does not
	// serialize its last million calls.
	leaseMinStretch = 64
	leaseMaxStretch = 1024

	leaseTick = time.Second
	leaseTTL  = 30 * time.Second
	leaseIdle = 5 * time.Second
	// leaseRetry is how long a node waits after a grant gave nothing, and leaseBusyRetry
	// after one that could not get the meter's lock, which is soon free again.
	leaseRetry     = time.Second
	leaseBusyRetry = 20 * time.Millisecond
	leaseOpTimeout = 5 * time.Second
	leaseReapBatch = 100
)

// LeaseOptions tunes RunLeases. Zero fields take the defaults.
type LeaseOptions struct {
	// Tick is how often counts are flushed into usage_daily and leases renewed.
	Tick time.Duration
	// TTL is how long a lease outlives its last renewal before another node takes it back.
	TTL time.Duration
	// Idle is how long a lease may go unused before the node returns it.
	Idle time.Duration
}

func (o LeaseOptions) withDefaults() LeaseOptions {
	if o.Tick <= 0 {
		o.Tick = leaseTick
	}
	if o.TTL <= 0 {
		o.TTL = leaseTTL
	}
	if o.Idle <= 0 {
		o.Idle = leaseIdle
	}
	return o
}

func lastStretch(limit int64) int64 {
	return min(max(limit/100, leaseMinStretch), leaseMaxStretch)
}

// meterLockKey is the advisory lock that exact checks and grants of a meter take.
func meterLockKey(projectID string, meter Meter) string {
	return "usage:" + projectID + ":" + string(meter)
}

type leaseKey struct {
	projectID string
	meter     Meter
	day       time.Time
}

// heldLease is what a node knows of one lease. limits is empty for a lease that only
// counts, which has no balance to run out of.
type heldLease struct {
	id      string
	balance int64
	slice   int64
	limits  []periodLimit
	used    time.Time
	asking  bool
	retryAt time.Time
}

type leaseAsk struct {
	key    leaseKey
	id     string
	limits []periodLimit
}

// allocator hands out this node's slices. Its balance only grows with a grant that
// committed, so it never holds more than the lease rows say.
type allocator struct {
	mu      sync.Mutex
	running bool
	held    map[leaseKey]*heldLease
	wake    chan struct{}
}

func newAllocator() *allocator {
	return &allocator{held: make(map[leaseKey]*heldLease), wake: make(chan struct{}, 1)}
}

func (a *allocator) start() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return false
	}
	a.running = true
	return true
}

// stop ends spending and returns the leases to give back.
func (a *allocator) stop() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.running = false
	var ids []string
	for _, h := range a.held {
		if h.id != "" {
			ids = append(ids, h.id)
		}
	}
	clear(a.held)
	return ids
}

func (a *allocator) isRunning() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.running
}

// take takes amount from the node's slice and returns the lease to count it on. When
// the node has none, or too little, it asks for one and reports false.
func (a *allocator) take(key leaseKey, amount int64, limits []periodLimit) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.running {
		return "", false
	}
	h := a.held[key]
	if h == nil {
		h = &heldLease{limits: limits}
		a.held[key] = h
	}
	h.used = time.Now()
	counting := len(h.limits) == 0
	if h.id == "" || (!counting && h.balance < amount) {
		a.ask(h)
		return "", false
	}
	if !counting {
		h.balance -= amount
		if h.balance < h.slice/2 {
			a.ask(h)
		}
	}
	return h.id, true
}

// ask queues a refill. The caller holds the lock.
func (a *allocator) ask(h *heldLease) {
	if h.asking || h.used.Before(h.retryAt) {
		return
	}
	h.asking = true
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *allocator) asks() []leaseAsk {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []leaseAsk
	for key, h := range a.held {
		if h.asking {
			out = append(out, leaseAsk{key: key, id: h.id, limits: h.limits})
		}
	}
	return out
}

// answer ends a refill. When it gave no lease, the node does not ask again before retry.
func (a *allocator) answer(key leaseKey, slice domain.UsageLeaseSlice, retry time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	h := a.held[key]
	if h == nil {
		return
	}
	h.asking = false
	if slice.LeaseID == "" {
		h.retryAt = time.Now().Add(retry)
		return
	}
	if h.id != slice.LeaseID {
		h.id, h.balance = slice.LeaseID, 0
	}
	h.balance += slice.Amount
	h.slice = slice.Amount
}

// lost forgets a lease that was taken back.
func (a *allocator) lost(key leaseKey, id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if h := a.held[key]; h != nil && h.id == id {
		h.id, h.balance, h.slice = "", 0, 0
	}
}

// sweep forgets the leases that are idle or of a past day and returns them, with the ones
// the node keeps.
func (a *allocator) sweep(today time.Time, idle time.Duration) (returned, kept []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for key, h := range a.held {
		stale := time.Since(h.used) >= idle || key.day.Before(today)
		if stale {
			delete(a.held, key)
		}
		switch {
		case h.id == "":
		case stale:
			returned = append(returned, h.id)
		default:
			kept = append(kept, h.id)
		}
	}
	return returned, kept
}

// forget drops the leases that a flush of flushed no longer found.
func (a *allocator) forget(flushed, alive []string) {
	gone := make(map[string]bool, len(flushed))
	for _, id := range flushed {
		gone[id] = true
	}
	for _, id := range alive {
		delete(gone, id)
	}
	if len(gone) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, h := range a.held {
		if gone[h.id] {
			h.id, h.balance, h.slice = "", 0, 0
		}
	}
}

// leaseStore is a Store whose meters nodes can lease. PGStore is one; a Store that is not
// decides every call itself.
type leaseStore interface {
	committed(ctx context.Context, tx DBTX, projectID string, meter Meter, limits []periodLimit) ([]domain.UsageCommitted, error)
	countedOrFailed(ctx context.Context, tx DBTX, projectID string, meter Meter, limits []periodLimit) ([]int64, error)
	revoke(ctx context.Context, tx DBTX, projectID string, meter Meter, from, to time.Time) (int64, error)
	spend(ctx context.Context, tx DBTX, projectID, leaseID string, amount int64) (bool, error)
	grant(ctx context.Context, db DBTX, projectID string, grant domain.UsageLeaseGrant) (domain.UsageLeaseSlice, error)
	flush(ctx context.Context, db DBTX, ids []string, ttl time.Duration) ([]string, error)
	giveBack(ctx context.Context, db DBTX, ids []string) (int64, error)
	reap(ctx context.Context, db DBTX, limit int) (int64, error)
}

var _ leaseStore = PGStore{}

func leaseScope() store.SystemScope { return store.NewSystemScope("usage-leases") }

func (PGStore) committed(ctx context.Context, tx DBTX, projectID string, meter Meter, limits []periodLimit) ([]domain.UsageCommitted, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, fmt.Errorf("read committed usage: %w", err)
	}
	froms, tos := windowBounds(limits)
	return store.New(tx).UsageCommitted(ctx, scope, meter, froms, tos)
}

// countedOrFailed is what a check in warn mode reads: it takes the meter's lock and reads what
// each limit has counted. A check that fails returns an error and leaves tx usable, so the call
// it was for goes through.
func (PGStore) countedOrFailed(ctx context.Context, tx DBTX, projectID string, meter Meter, limits []periodLimit) ([]int64, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, fmt.Errorf("check usage: %w", err)
	}
	froms, tos := windowBounds(limits)
	counts, failure, err := store.New(tx).CountUsageToCheck(ctx, scope, meterLockKey(projectID, meter), meter, froms, tos)
	if err != nil {
		return nil, err
	}
	if failure != "" {
		return nil, fmt.Errorf("check usage: %s", failure)
	}
	return counts, nil
}

func windowBounds(limits []periodLimit) (froms, tos []time.Time) {
	froms = make([]time.Time, len(limits))
	tos = make([]time.Time, len(limits))
	for i, pl := range limits {
		froms[i], tos[i] = pl.window.Start, pl.window.End
	}
	return froms, tos
}

func (PGStore) revoke(ctx context.Context, tx DBTX, projectID string, meter Meter, from, to time.Time) (int64, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, fmt.Errorf("revoke usage leases: %w", err)
	}
	return store.New(tx).RevokeUsageLeases(ctx, scope, meter, from, to)
}

func (PGStore) spend(ctx context.Context, tx DBTX, projectID, leaseID string, amount int64) (bool, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return false, fmt.Errorf("spend usage lease: %w", err)
	}
	return store.New(tx).SpendUsageLease(ctx, scope, leaseID, amount)
}

func (PGStore) grant(ctx context.Context, db DBTX, projectID string, grant domain.UsageLeaseGrant) (domain.UsageLeaseSlice, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return domain.UsageLeaseSlice{}, fmt.Errorf("grant usage lease: %w", err)
	}
	return store.New(db).GrantUsageLease(ctx, scope, grant)
}

func (PGStore) flush(ctx context.Context, db DBTX, ids []string, ttl time.Duration) ([]string, error) {
	return store.New(db).FlushUsageLeases(ctx, leaseScope(), ids, ttl)
}

func (PGStore) giveBack(ctx context.Context, db DBTX, ids []string) (int64, error) {
	return store.New(db).ReturnUsageLeases(ctx, leaseScope(), ids)
}

func (PGStore) reap(ctx context.Context, db DBTX, limit int) (int64, error) {
	return store.New(db).ReapUsageLeases(ctx, leaseScope(), limit)
}

// spendLease counts amount on this node's slice, in the caller's transaction. It reports
// false when the call has to be decided in the database.
func (s *Service) spendLease(ctx context.Context, tx DBTX, projectID string, meter Meter, amount int64, limits []periodLimit, now time.Time) (bool, error) {
	leases, ok := s.store.(leaseStore)
	if !ok || !s.leases.isRunning() {
		return false, nil
	}
	if s.mode == ModeDisabled {
		limits = nil
	}
	// A warning needs the exact count.
	if s.mode == ModeWarn && len(limits) > 0 {
		return false, nil
	}
	key := leaseKey{projectID: projectID, meter: meter, day: Day(now)}
	id, ok := s.leases.take(key, amount, limits)
	if !ok {
		recordLeaseAdmission(ctx, admissionDatabase)
		return false, nil
	}
	spent, err := leases.spend(ctx, tx, projectID, id, amount)
	if err != nil {
		return false, degraded("record "+string(meter), err)
	}
	if !spent {
		s.leases.lost(key, id)
		recordLeaseAdmission(ctx, admissionDatabase)
		return false, nil
	}
	recordLeaseAdmission(ctx, admissionLease)
	return true, nil
}

// RunLeases keeps this node's leases until ctx ends, then gives them back. Admit leases
// allowances only while it runs; without it every call is decided in the database. It
// returns an error when the leases could not be given back, which then expire.
func (s *Service) RunLeases(ctx context.Context) error {
	leases, ok := s.store.(leaseStore)
	if !ok || s.db == nil {
		<-ctx.Done()
		return nil
	}
	if !s.leases.start() {
		return errors.New("usage: leases are already running")
	}
	ticker := time.NewTicker(s.leaseOptions.Tick)
	defer ticker.Stop()
	var reaped time.Time
	for {
		select {
		case <-ctx.Done():
			return s.drainLeases(ctx, leases)
		case <-s.leases.wake:
			runRecovered("usage lease refill", func() { s.refillLeases(ctx, leases) })
		case <-ticker.C:
			runRecovered("usage lease pass", func() {
				s.flushLeases(ctx, leases)
				if time.Since(reaped) >= s.leaseOptions.TTL/6 {
					s.reapLeases(ctx, leases)
					reaped = time.Now()
				}
			})
		}
	}
}

// runRecovered is telemetry.RunRecovered, which imports this package: a pass that panics is logged and ends only
// itself.
func runRecovered(task string, pass func()) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("background task panicked", "task", task, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	pass()
}

// leaseContext lets a lease operation finish when the node starts to stop, so the node
// knows what it holds.
func leaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), leaseOpTimeout)
}

func (s *Service) refillLeases(ctx context.Context, leases leaseStore) {
	for _, ask := range s.leases.asks() {
		if ctx.Err() != nil {
			return
		}
		grant := domain.UsageLeaseGrant{
			LockKey:  meterLockKey(ask.key.projectID, ask.key.meter),
			LeaseID:  ask.id,
			Meter:    ask.key.meter,
			Day:      ask.key.day,
			Share:    leaseShare,
			MaxSlice: leaseMaxSlice,
			TTL:      s.leaseOptions.TTL,
		}
		for _, pl := range ask.limits {
			grant.Limits = append(grant.Limits, domain.UsageLeaseLimit{
				From: pl.window.Start, To: pl.window.End, Limit: pl.limit, LastStretch: lastStretch(pl.limit),
			})
		}
		opCtx, cancel := leaseContext(ctx)
		slice, err := leases.grant(opCtx, s.db, ask.key.projectID, grant)
		cancel()
		retry := leaseRetry
		switch {
		case errors.Is(err, store.ErrUsageLeaseBusy):
			retry = leaseBusyRetry
			recordLeaseRefill(ctx, refillBusy)
		case err != nil:
			s.logger.WarnContext(ctx, "usage lease refill failed", "project_id", ask.key.projectID,
				"meter", ask.key.meter, "error", err)
			recordLeaseRefill(ctx, refillFailed)
		case slice.LeaseID == "":
			recordLeaseRefill(ctx, refillNothingLeft)
		default:
			recordLeaseRefill(ctx, refillGranted)
		}
		s.leases.answer(ask.key, slice, retry)
	}
}

func (s *Service) flushLeases(ctx context.Context, leases leaseStore) {
	returned, kept := s.leases.sweep(Day(s.now()), s.leaseOptions.Idle)
	opCtx, cancel := leaseContext(ctx)
	defer cancel()
	if len(returned) > 0 {
		n, err := leases.giveBack(opCtx, s.db, returned)
		if err != nil {
			s.logger.WarnContext(ctx, "returning idle usage leases failed", "leases", len(returned), "error", err)
		}
		recordLeaseReturns(ctx, returnIdle, n)
	}
	if len(kept) == 0 {
		return
	}
	alive, err := leases.flush(opCtx, s.db, kept, s.leaseOptions.TTL)
	if err != nil {
		s.logger.WarnContext(ctx, "flushing usage leases failed", "leases", len(kept), "error", err)
		return
	}
	s.leases.forget(kept, alive)
}

func (s *Service) reapLeases(ctx context.Context, leases leaseStore) {
	opCtx, cancel := leaseContext(ctx)
	defer cancel()
	n, err := leases.reap(opCtx, s.db, leaseReapBatch)
	if err != nil {
		s.logger.WarnContext(ctx, "reaping expired usage leases failed", "error", err)
		return
	}
	if n > 0 {
		s.logger.InfoContext(ctx, "reaped expired usage leases", "leases", n)
		recordLeaseReturns(ctx, returnExpired, n)
	}
}

func (s *Service) drainLeases(ctx context.Context, leases leaseStore) error {
	ids := s.leases.stop()
	if len(ids) == 0 {
		return nil
	}
	opCtx, cancel := leaseContext(ctx)
	defer cancel()
	n, err := leases.giveBack(opCtx, s.db, ids)
	if err != nil {
		return fmt.Errorf("usage: return %d leases on shutdown: %w", len(ids), err)
	}
	recordLeaseReturns(ctx, returnDrain, n)
	return nil
}
