// Package usage records usage meters per project and enforces per-project limits from
// config. See README.md for the interface and the rules callers rely on.
package usage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/store"
)

// Options builds a Service.
type Options struct {
	// Store is the meter sink. Required.
	Store Store
	// DB runs reads that have no caller transaction: Check, Status, Report, Reconcile.
	// It may be nil when the Store ignores the transaction (MemoryStore).
	DB DBTX
	// Limits is the config loaded at start. Nil means no limits.
	Limits *Limits
	// Mode is enforce, warn, or disabled. Empty means enforce.
	Mode Mode
	// Counts is the optional count cache for Check and Status. Admission never reads it.
	Counts *Counts
	// Now is the clock. Nil uses time.Now.
	Now func() time.Time
	// Logger receives warn-mode breaches and degraded reads. Nil uses slog.Default.
	Logger *slog.Logger
	// OnBreach is called for each limit breach that warn mode lets through.
	OnBreach func(*OverLimitError)
	// Leases tunes RunLeases.
	Leases LeaseOptions
}

// Service is the Usage module.
type Service struct {
	store    Store
	db       DBTX
	limits   *Limits
	mode     Mode
	counts   *Counts
	now      func() time.Time
	logger   *slog.Logger
	onBreach func(*OverLimitError)

	leases       *allocator
	leaseOptions LeaseOptions
}

// New returns a Service. It fails when Store is missing or Mode is not a known mode.
func New(opts Options) (*Service, error) {
	if opts.Store == nil {
		return nil, errors.New("usage: store is required")
	}
	mode, err := ParseMode(string(opts.Mode))
	if err != nil {
		return nil, err
	}
	s := &Service{
		store:    opts.Store,
		db:       opts.DB,
		limits:   opts.Limits,
		mode:     mode,
		counts:   opts.Counts,
		now:      opts.Now,
		logger:   opts.Logger,
		onBreach: opts.OnBreach,

		leases:       newAllocator(),
		leaseOptions: opts.Leases.withDefaults(),
	}
	if s.limits == nil {
		s.limits = NoLimits()
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	return s, nil
}

// Mode returns the enforcement mode.
func (s *Service) Mode() Mode { return s.mode }

// Limit returns the configured value of key for the project. The second result is false
// when the project has no such limit (USE-Q15).
func (s *Service) Limit(projectID string, key LimitKey) (int64, bool) {
	return s.limits.Lookup(projectID, key)
}

// Record adds amount to the project's meter in the caller's transaction, with no limit
// check. Use it for usage that already happened, such as cost. A zero amount does nothing.
// A store failure returns a *DegradedError.
func (s *Service) Record(ctx context.Context, tx DBTX, projectID string, meter Meter, amount int64) error {
	if err := validateAmount(meter, amount); err != nil {
		return err
	}
	if amount == 0 {
		return nil
	}
	if projectID == "" {
		return errors.New("usage: project id is required")
	}
	tx = s.txOrDB(tx)
	if err := s.store.Add(ctx, tx, projectID, meter, s.now(), amount); err != nil {
		return degraded("record "+string(meter), err)
	}
	return nil
}

// Receipt is returned by Admit. Call Applied after the caller's transaction commits so
// the count cache moves with the committed row. A zero Receipt does nothing.
type Receipt struct {
	svc       *Service
	projectID string
	meter     Meter
	amount    int64
	at        time.Time
}

// Applied updates the count cache after commit. Skipping it is safe: the cache expires and
// Reconcile repairs it, and admission never reads the cache.
func (r Receipt) Applied(ctx context.Context) {
	if r.svc == nil || r.svc.counts == nil {
		return
	}
	r.svc.counts.Applied(ctx, r.projectID, r.meter, r.amount, r.at)
}

type periodLimit struct {
	key    LimitKey
	window Window
	limit  int64
}

// windowName names the day or month the limit is counting.
func (p periodLimit) windowName() string {
	if p.window.Period == PeriodMonth {
		return p.window.Start.Format("2006-01")
	}
	return p.window.Start.Format(time.DateOnly)
}

// Admit checks the project's limits for meter and, when they allow it, records amount, as
// one step in the caller's transaction. It is the write path for anything a limit can
// refuse, such as a new run.
//
// A call that would pass a limit returns *OverLimitError and writes nothing. A call that
// reaches the limit exactly is allowed; the next one is refused (USE-029, USE-030). While
// RunLeases runs, most calls are counted on a slice this node leased, with one statement
// and no lock. The rest, including every call in the last stretch of a limit, take a
// per-project advisory lock that serializes the check and the write, so two callers at
// limit minus one see exactly one allowed (USE-036). Projects with no limit never take
// the lock.
//
// The call that uses up a limit publishes usage.limit_reached in the same transaction.
//
// In enforce mode a store failure while checking fails closed with *DegradedError
// (USE-Q8). In warn mode the breach is reported and the call goes through, and a failed
// check fails open without ending the caller's transaction. In disabled mode the check is skipped and the meter is still recorded.
func (s *Service) Admit(ctx context.Context, tx DBTX, projectID string, meter Meter, amount int64) (Receipt, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "usage.Admit")
	defer span.End()
	span.SetAttributes(attribute.String("usage.meter", string(meter)))

	if err := validateAmount(meter, amount); err != nil {
		return Receipt{}, err
	}
	if amount == 0 {
		return Receipt{}, nil
	}
	if projectID == "" {
		return Receipt{}, errors.New("usage: project id is required")
	}

	tx = s.txOrDB(tx)
	now := s.now()
	limits := s.periodLimits(projectID, meter, now)
	receipt := Receipt{svc: s, projectID: projectID, meter: meter, amount: amount, at: now}
	spent, err := s.spendLease(ctx, tx, projectID, meter, amount, limits, now)
	if err != nil {
		return Receipt{}, err
	}
	span.SetAttributes(attribute.Bool("usage.leased", spent))
	if spent {
		return receipt, nil
	}
	var reached []periodLimit
	if s.mode != ModeDisabled && len(limits) > 0 {
		if reached, err = s.check(ctx, tx, projectID, meter, amount, limits); err != nil {
			return Receipt{}, err
		}
	}
	if err := s.store.Add(ctx, tx, projectID, meter, now, amount); err != nil {
		return Receipt{}, degraded("record "+string(meter), err)
	}
	for _, pl := range reached {
		if err := s.store.LimitReached(ctx, tx, projectID, pl.key, pl.windowName(), pl.limit); err != nil {
			return Receipt{}, degraded("announce "+string(pl.key), err)
		}
	}
	return receipt, nil
}

func validateAmount(meter Meter, amount int64) error {
	if !meter.Valid() {
		return fmt.Errorf("usage: unknown meter %q", string(meter))
	}
	if amount < 0 {
		return fmt.Errorf("usage: negative amount %d for meter %s", amount, meter)
	}
	return nil
}

// AdmitRun counts one run on the runs meter. Whatever its kind, a run counts once: a child
// run (step.invoke), a replay, a scheduled, batch, or event-triggered run, and a run that
// later ends in dead_letter all count. Retries (Attempt above 1) and idempotent repeats
// count nothing and are never refused, because their run was already admitted. Steps and
// activities have no entry point here, so they cannot count. A run refused by a limit is
// not counted (USE-008).
func (s *Service) AdmitRun(ctx context.Context, tx DBTX, run RunMeta) (Receipt, error) {
	if run.Kind == "" {
		return Receipt{}, errors.New("usage: run kind is required")
	}
	if run.Attempt > 1 || run.Repeat {
		return Receipt{}, nil
	}
	return s.Admit(ctx, tx, run.ProjectID, MeterRuns, 1)
}

// AdmitResource checks a counted-resource limit (jobs, environments, members, log drains,
// channels, cron schedules, workers, event triggers) before the caller inserts one more row, in the
// caller's transaction. count must count the project's current rows with the same
// transaction. A lock serializes the count and the insert for the project and resource,
// so two creates at limit minus one see exactly one succeed (USE-043).
//
// At or above the limit returns *OverLimitError, so lowering a limit below current usage
// leaves existing rows alone and refuses new ones (USE-125). A lock or count failure fails
// closed with *DegradedError and the caller writes no row (USE-044). Disabled mode skips
// the check.
//
// The create that takes the last place publishes usage.limit_reached in the caller's
// transaction. Without one nothing is published, because the row may never be written.
func (s *Service) AdmitResource(ctx context.Context, tx DBTX, projectID string, key LimitKey, count func(context.Context) (int64, error)) error {
	if projectID == "" {
		return errors.New("usage: project id is required")
	}
	if !isResourceKey(key) {
		return fmt.Errorf("usage: %q is not a counted resource", string(key))
	}
	if s.mode == ModeDisabled {
		return nil
	}
	limit, ok := s.limits.Lookup(projectID, key)
	if !ok {
		return nil
	}
	callerTx := tx != nil
	tx = s.txOrDB(tx)

	var used int64
	err := s.keepCallerTx(ctx, tx, callerTx, func() error {
		if err := s.store.Lock(ctx, tx, resourceLockKey(projectID, key)); err != nil {
			return err
		}
		var err error
		used, err = count(ctx)
		return err
	})
	if err != nil {
		return s.checkFailed("count "+string(key), err)
	}
	if used < limit {
		if callerTx && used == limit-1 {
			if err := s.store.LimitReached(ctx, tx, projectID, key, "", limit); err != nil {
				return degraded("announce "+string(key), err)
			}
		}
		return nil
	}
	breach := &OverLimitError{ProjectID: projectID, Kind: string(key), Limit: limit, Used: used}
	if s.mode == ModeWarn {
		s.warn(breach)
		return nil
	}
	return breach
}

// keepCallerTx runs check, which reads with tx. A statement that fails ends the caller's
// transaction, so in warn mode, where a failed check lets the call through, check runs behind a
// savepoint of it.
func (s *Service) keepCallerTx(ctx context.Context, tx DBTX, callerTx bool, check func() error) error {
	beginner, ok := tx.(store.TxBeginner)
	if !ok || !callerTx || s.mode != ModeWarn {
		return check()
	}
	savepoint, err := beginner.Begin(ctx)
	if err != nil {
		return err
	}
	if err := check(); err != nil {
		return errors.Join(err, savepoint.Rollback(context.WithoutCancel(ctx)))
	}
	return savepoint.Commit(ctx)
}

// txOrDB returns tx, or the service's own connection when the caller has no transaction.
// Without a transaction the lock is released as soon as the statement ends, so a caller
// that needs the check and its write to be atomic must pass its transaction.
func (s *Service) txOrDB(tx DBTX) DBTX {
	if tx == nil {
		return s.db
	}
	return tx
}

func (s *Service) periodLimits(projectID string, meter Meter, now time.Time) []periodLimit {
	var out []periodLimit
	for _, p := range []Period{PeriodDay, PeriodMonth} {
		key := MeterLimitKey(meter, p)
		if limit, ok := s.limits.Lookup(projectID, key); ok {
			out = append(out, periodLimit{key: key, window: WindowAt(p, now), limit: limit})
		}
	}
	return out
}

// check reports a breach, or the limits that this amount uses up.
func (s *Service) check(ctx context.Context, tx DBTX, projectID string, meter Meter, amount int64, limits []periodLimit) ([]periodLimit, error) {
	counts, err := s.lockAndCount(ctx, tx, projectID, meter, amount, limits)
	if err != nil {
		return nil, s.checkFailed("read usage", err)
	}

	var breach *OverLimitError
	var reached []periodLimit
	for i, pl := range limits {
		used := counts[i]
		// limit-used cannot overflow: used and limit are non-negative.
		if used < pl.limit && pl.limit-used <= amount {
			reached = append(reached, pl)
		}
		if pl.limit-used < amount {
			// A later period ends later, so the last breach is the one the caller waits for.
			breach = &OverLimitError{
				ProjectID: projectID,
				Kind:      string(pl.key),
				Meter:     meter,
				Limit:     pl.limit,
				Used:      used,
				ResetAt:   pl.window.End,
			}
		}
	}
	if breach == nil {
		return reached, nil
	}
	if s.mode == ModeWarn {
		s.warn(breach)
		return reached, nil
	}
	return nil, breach
}

// lockAndCount takes the meter's lock until the transaction ends and returns what each limit has
// counted. In warn mode an error leaves the caller's transaction usable.
func (s *Service) lockAndCount(ctx context.Context, tx DBTX, projectID string, meter Meter, amount int64, limits []periodLimit) ([]int64, error) {
	if leases, ok := s.store.(leaseStore); ok && s.mode == ModeWarn {
		return leases.countedOrFailed(ctx, tx, projectID, meter, limits)
	}
	if err := s.store.Lock(ctx, tx, meterLockKey(projectID, meter)); err != nil {
		return nil, err
	}
	return s.countedToDecide(ctx, tx, projectID, meter, amount, limits)
}

// countedToDecide returns what each limit has counted, for a caller holding the meter's
// lock. When the amount would fit a limit but not beside the slices nodes hold, it takes
// those slices back first, so an unused slice never refuses a call. It leaves the others
// alone: what they hold has room reserved that this call does not need.
//
//nolint:cyclop,gocognit,gocyclo // admission steps run in order and restructuring them is a rate limit review
func (s *Service) countedToDecide(ctx context.Context, tx DBTX, projectID string, meter Meter, amount int64, limits []periodLimit) ([]int64, error) {
	counts := make([]int64, len(limits))
	leases, ok := s.store.(leaseStore)
	if !ok {
		for i, pl := range limits {
			used, err := s.store.Used(ctx, tx, projectID, meter, pl.window.Start, pl.window.End)
			if err != nil {
				return nil, err
			}
			counts[i] = used
		}
		return counts, nil
	}

	committed, err := leases.committed(ctx, tx, projectID, meter, limits)
	if err != nil {
		return nil, err
	}
	var from, to time.Time
	for i, pl := range limits {
		room := pl.limit - committed[i].Used
		if s.mode != ModeEnforce || room < amount || room-committed[i].Leased >= amount {
			continue
		}
		if from.IsZero() || pl.window.Start.Before(from) {
			from = pl.window.Start
		}
		if pl.window.End.After(to) {
			to = pl.window.End
		}
	}
	if !from.IsZero() {
		revoked, err := leases.revoke(ctx, tx, projectID, meter, from, to)
		if err != nil {
			return nil, err
		}
		recordLeaseReturns(ctx, returnRevoked, revoked)
		if committed, err = leases.committed(ctx, tx, projectID, meter, limits); err != nil {
			return nil, err
		}
	}
	for i := range limits {
		counts[i] = committed[i].Used
	}
	return counts, nil
}

// RunKind is what started a run. Every kind counts once (USE-Q4).
type RunKind string

// Run kinds.
const (
	RunKindJob      RunKind = "job"
	RunKindPipeline RunKind = "pipeline"
	RunKindWorkflow RunKind = "workflow"
	RunKindChild    RunKind = "child"
	RunKindReplay   RunKind = "replay"
	RunKindAgent    RunKind = "agent"
	RunKindExternal RunKind = "external"
)

// RunMeta describes one run for AdmitRun.
type RunMeta struct {
	ProjectID string
	Kind      RunKind
	// Attempt is 1 for the first attempt. Later attempts of the same run never count.
	Attempt int
	// Repeat is true when an idempotency key matched an existing run, so the caller
	// returns the first run and nothing new is counted (USE-006).
	Repeat bool
}

// checkFailed applies USE-Q8: a hard limit that cannot be checked fails closed.
func (s *Service) checkFailed(op string, err error) error {
	if s.mode == ModeWarn {
		s.logger.Warn("usage limit check failed, allowing in warn mode", "op", op, "error", err)
		return nil
	}
	return degraded(op, err)
}

func (s *Service) warn(breach *OverLimitError) {
	s.logger.Warn("usage limit exceeded, allowing in warn mode",
		"project_id", breach.ProjectID, "limit_key", breach.Kind,
		"limit", breach.Limit, "used", breach.Used)
	if s.onBreach != nil {
		s.onBreach(breach)
	}
}

// resourceLockKey is the advisory lock a create of a counted resource takes.
func resourceLockKey(scopeID string, key LimitKey) string {
	return "usage:" + scopeID + ":" + string(key)
}

func isResourceKey(key LimitKey) bool {
	return slices.Contains(ResourceKeys(), key)
}
