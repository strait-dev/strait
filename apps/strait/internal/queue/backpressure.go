package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/store"
)

// Per-project enqueue backpressure.
//
// Simple token bucket implemented in Postgres. The row is refilled on
// every consume: new_tokens = min(max, old_tokens + floor((now - last_refill) * refill_per_sec)).
// If the resulting balance is > 0, we decrement by 1 and allow the
// enqueue; otherwise we return ErrEnqueueThrottled with a RetryAfter
// estimate derived from refill_per_sec.

// ErrEnqueueThrottled is returned when a project exhausts its token
// bucket. Callers can check RetryAfter via AsThrottled.
var ErrEnqueueThrottled = errors.New("enqueue throttled: project rate limit exceeded")

// ThrottledError wraps ErrEnqueueThrottled with the suggested retry delay.
type ThrottledError struct {
	ProjectID  string
	RetryAfter time.Duration
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("enqueue throttled: project %s retry after %v", e.ProjectID, e.RetryAfter)
}

func (e *ThrottledError) Unwrap() error { return ErrEnqueueThrottled }

// AsThrottled returns (*ThrottledError, true) if err wraps ErrEnqueueThrottled.
func AsThrottled(err error) (*ThrottledError, bool) {
	if t, ok := errors.AsType[*ThrottledError](err); ok {
		return t, true
	}
	return nil, false
}

// BackpressureConfig controls the bucket parameters used when a project
// has no explicit project_rate_limits row yet.
type BackpressureConfig struct {
	DefaultMaxTokens    int
	DefaultRefillPerSec int
	LocalLeaseSize      int
}

// Backpressure consults the project_rate_limits table to enforce a
// DB-side token bucket per project.
type Backpressure struct {
	db           store.DBTX
	cfg          BackpressureConfig
	enabled      bool
	mu           sync.Mutex
	localLeases  map[string]int
	leaseRefills map[string]*leaseRefill
	// refilling says that RunRefills runs. refillsAsked holds the projects it was asked to refill
	// and gave nothing yet.
	refilling    bool
	refillQueue  chan string
	refillsAsked map[string]struct{}
}

type leaseRefill struct {
	done chan struct{}
	err  error
}

// NewBackpressure builds a backpressure controller. When enabled is
// false, TryConsume is a no-op that always allows.
//
// Defaults only fill zero-value fields, not explicit zeros set by the
// caller: the zero-value struct is treated as "please apply sensible
// defaults" while a caller that wants a strictly capped bucket with no
// refill sets DefaultMaxTokens to a positive value and leaves
// DefaultRefillPerSec at zero to mean "no refill". A negative value is
// always rejected as user error.
func NewBackpressure(db store.DBTX, cfg BackpressureConfig, enabled bool) *Backpressure {
	if cfg.DefaultMaxTokens < 0 {
		cfg.DefaultMaxTokens = 0
	}
	if cfg.DefaultRefillPerSec < 0 {
		cfg.DefaultRefillPerSec = 0
	}
	if cfg.DefaultMaxTokens == 0 && cfg.DefaultRefillPerSec == 0 {
		cfg.DefaultMaxTokens = 1000
		cfg.DefaultRefillPerSec = 100
	}
	if cfg.LocalLeaseSize <= 0 {
		cfg.LocalLeaseSize = 32
	}
	return &Backpressure{
		db:           db,
		cfg:          cfg,
		enabled:      enabled,
		localLeases:  make(map[string]int),
		leaseRefills: make(map[string]*leaseRefill),
		refillQueue:  make(chan string, refillQueueSize),
		refillsAsked: make(map[string]struct{}),
	}
}

// TryConsume reserves one token from the project's bucket. Returns nil
// on success or *ThrottledError on exhaustion. Passes through
// unexpected DB errors so callers can distinguish throttle from outage.
func (b *Backpressure) TryConsume(ctx context.Context, projectID string) error {
	if b == nil {
		return nil
	}
	return b.tryConsumeNOn(ctx, b.db, projectID, 1)
}

// TryConsumeN reserves n tokens from the project's bucket. Used by
// EnqueueBatch so the batch is rejected atomically when the bucket
// cannot satisfy the full request.
func (b *Backpressure) TryConsumeN(ctx context.Context, projectID string, n int) error {
	if b == nil {
		return nil
	}
	return b.tryConsumeNOn(ctx, b.db, projectID, n)
}

// TryConsumeInTx reserves one token inside the caller's transaction so enqueue
// admission and row insertion can commit or roll back together.
//
// The caller owns the commit, so this never fills the process-local lease: a
// lease taken here would stay in memory when the transaction rolls back and the
// bucket row gets the tokens back, and the project would be admitted more than
// the bucket kept. A token already in the lease is spent; otherwise exactly one
// token is taken in the transaction. A caller that begins and ends its own
// transaction uses TryConsumeInManagedTx to keep the lease.
func (b *Backpressure) TryConsumeInTx(ctx context.Context, tx store.DBTX, projectID string) error {
	return b.tryConsumeInCallerTx(ctx, tx, projectID, 1)
}

// TryConsumeNInTx is the transactional form used when callers need token
// consumption to succeed or fail atomically with surrounding writes. It never
// fills the local lease, for the reason given at TryConsumeInTx.
func (b *Backpressure) TryConsumeNInTx(ctx context.Context, tx store.DBTX, projectID string, n int) error {
	return b.tryConsumeInCallerTx(ctx, tx, projectID, n)
}

// PrepareLease tops the process lease of a project up to want tokens, in one
// statement of its own. Call it holding no transaction: a transaction that
// fills the lease keeps the bucket row locked until it commits, and every other
// transaction of the project waits for that row meanwhile. A transaction that
// begins after this finds the tokens in the lease and takes none from the row.
//
// want is capped at maxPreparedLease, and a top-up takes at least a whole lease
// so that the next calls find tokens. It is best effort. The bucket is the
// authority, so a project it cannot give tokens to (empty, or a database error)
// leaves the lease as it was and the enqueue that needs a token asks the bucket
// itself and is throttled there.
func (b *Backpressure) PrepareLease(ctx context.Context, projectID string, want int) {
	if b == nil || !b.admits(projectID, 1, b.db) || b.cfg.LocalLeaseSize <= 1 {
		return
	}
	want = min(want, b.maxPreparedLease())
	for {
		b.mu.Lock()
		have := b.localLeases[projectID]
		if have >= want {
			b.mu.Unlock()
			return
		}
		refill := b.leaseRefills[projectID]
		if refill == nil {
			refill = &leaseRefill{done: make(chan struct{})}
			b.leaseRefills[projectID] = refill
			b.mu.Unlock()
			take := min(max(want-have, b.localLeaseSize()), b.maxPreparedLease())
			granted, err := b.consumeTokens(ctx, b.db, projectID, take)
			if err != nil {
				granted = 0
			}
			b.endLeaseRefill(projectID, refill, granted, err)
			return
		}
		b.mu.Unlock()
		if waitForLeaseRefill(ctx, refill) != nil {
			return
		}
	}
}

// preparedLeaseBucketShare divides the bucket into the most one process may hold.
const preparedLeaseBucketShare = 8

// maxPreparedLeaseTokens is the largest lease PrepareLease builds whatever the bucket holds.
const maxPreparedLeaseTokens = 128

// TryConsumeInManagedTx reserves one token on a transaction the caller begins
// and ends itself. The lease the refill takes from the bucket is credited to
// memory only when settle(true) reports the commit; settle(false) after a
// rollback credits nothing, because the bucket row got the tokens back. Callers
// that wait on the refill wait for settle, so settle must always be called:
// defer settle(false) right after this returns, and call settle(true) after a
// successful commit. Calling settle again is a no-op.
func (b *Backpressure) TryConsumeInManagedTx(ctx context.Context, tx store.DBTX, projectID string) (settle func(committed bool), err error) {
	noop := func(bool) {}
	if !b.admits(projectID, 1, tx) {
		return noop, nil
	}
	if b.cfg.LocalLeaseSize <= 1 {
		return noop, b.tryConsumeNOnDB(ctx, tx, projectID, 1)
	}
	for {
		refill, owner := b.beginLocalLeaseRefill(projectID)
		if owner {
			return b.leadLeaseRefillInTx(ctx, tx, projectID, refill)
		}
		if refill == nil {
			return noop, nil
		}
		if waitErr := waitForLeaseRefill(ctx, refill); waitErr != nil {
			return noop, waitErr
		}
	}
}

// waitForLeaseRefill waits for the leader of a refill to end it. A nil error
// means the caller looks at the lease again. The leader's own context ending
// says nothing about this caller, so that error does not fail it: it refills
// for itself.
func waitForLeaseRefill(ctx context.Context, refill *leaseRefill) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-refill.done:
		if refill.err != nil && (!isContextError(refill.err) || ctx.Err() != nil) {
			return refill.err
		}
		return nil
	}
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// LowestAvailableTokens reads the balance of the emptiest project bucket, with
// the refill it has earned since its last take: the stored balance of an idle
// bucket stays low until the next take. It reports false when there is no bucket
// to read. Used by a scheduler sampler to populate the
// backpressure_tokens_available gauge. Read-only. The table holds one row per
// project and has no index on a column a take sets, because one would make every
// take a non-HOT update; the query scans the rows once per sample instead.
func (b *Backpressure) LowestAvailableTokens(ctx context.Context) (tokens int64, ok bool, err error) {
	if b == nil || !b.enabled {
		return 0, false, nil
	}
	err = b.db.QueryRow(ctx, `
		SELECT LEAST(max_tokens, tokens + GREATEST(0,
				FLOOR(EXTRACT(EPOCH FROM (NOW() - last_refill_at)) * refill_per_sec)))::bigint AS available
		FROM project_rate_limits
		ORDER BY available
		LIMIT 1
	`).Scan(&tokens)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("sample backpressure tokens: %w", err)
	}
	return tokens, true, nil
}

// maxPreparedLease bounds the tokens a process holds for a project that it took
// ahead of its transactions. They stay in memory until spent and no other
// process can use them, so the bound is an eighth of the bucket, and never below
// a lease.
func (b *Backpressure) maxPreparedLease() int {
	return min(max(b.cfg.DefaultMaxTokens/preparedLeaseBucketShare, b.localLeaseSize()), maxPreparedLeaseTokens)
}

func (b *Backpressure) tryConsumeInCallerTx(ctx context.Context, tx store.DBTX, projectID string, n int) error {
	if !b.admits(projectID, n, tx) {
		return nil
	}
	if n == 1 && b.cfg.LocalLeaseSize > 1 && b.takeLocalLease(projectID) {
		return nil
	}
	return b.tryConsumeNOnDB(ctx, tx, projectID, n)
}

// leadLeaseRefillInTx takes a whole lease from the bucket on tx and hands the
// credit to the returned settle.
func (b *Backpressure) leadLeaseRefillInTx(ctx context.Context, tx store.DBTX, projectID string, refill *leaseRefill) (func(bool), error) {
	granted, err := b.consumeLease(ctx, tx, projectID)
	if err != nil {
		b.endLeaseRefill(projectID, refill, 0, err)
		return func(bool) {}, err
	}
	var once sync.Once
	return func(committed bool) {
		once.Do(func() {
			credit := 0
			if committed && granted > 1 {
				credit = granted - 1
			}
			b.endLeaseRefill(projectID, refill, credit, nil)
		})
	}, nil
}

// admits reports whether a consume of n tokens for projectID has anything to do.
func (b *Backpressure) admits(projectID string, n int, db store.DBTX) bool {
	return b != nil && b.enabled && projectID != "" && n > 0 && db != nil
}

// addLocalLease credits tokens the process may spend without asking the bucket.
func (b *Backpressure) addLocalLease(projectID string, n int) {
	b.mu.Lock()
	b.creditLocked(projectID, n)
	b.mu.Unlock()
}

// takeLocalLeaseN takes n tokens of the lease, or none when it holds fewer.
func (b *Backpressure) takeLocalLeaseN(projectID string, n int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.localLeases[projectID] >= n {
		b.localLeases[projectID] -= n
		b.leaseSpentLocked(projectID)
		return true
	}
	return false
}

func (b *Backpressure) takeLocalLease(projectID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.localLeases[projectID] > 0 {
		b.localLeases[projectID]--
		b.leaseSpentLocked(projectID)
		return true
	}
	return false
}

// tryConsumeNOn is the atomic bucket-decrement path. It relies on
// PostgreSQL's intrinsic row locking in INSERT ... ON CONFLICT DO UPDATE
// so the refilled balance is recomputed from the locked existing row
// (not from a pre-lock CTE snapshot). The WHERE clause on the DO UPDATE
// gates the decrement atomically; on throttle the UPDATE is skipped and
// the statement returns no rows.
//
// The INSERT path is gated by an inline `WHERE $2 >= $4` so a brand-new
// project never gets inserted with a negative or zero-tokens row when
// the request cannot be satisfied by the default bucket.
func (b *Backpressure) tryConsumeNOn(ctx context.Context, db store.DBTX, projectID string, n int) error {
	if b == nil {
		return nil
	}
	if !b.enabled {
		return nil
	}
	if projectID == "" {
		return nil
	}
	if n <= 0 {
		return nil
	}
	if db == nil {
		return nil
	}

	if n == 1 && b.cfg.LocalLeaseSize > 1 {
		return b.tryConsumeWithLocalLease(ctx, db, projectID)
	}

	return b.tryConsumeNOnDB(ctx, db, projectID, n)
}

func (b *Backpressure) tryConsumeWithLocalLease(ctx context.Context, db store.DBTX, projectID string) error {
	for {
		refill, owner := b.beginLocalLeaseRefill(projectID)
		if owner {
			return b.finishLocalLeaseRefill(ctx, db, projectID, refill)
		}
		if refill == nil {
			return nil
		}

		if err := waitForLeaseRefill(ctx, refill); err != nil {
			return err
		}
	}
}

func (b *Backpressure) beginLocalLeaseRefill(projectID string) (*leaseRefill, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.localLeases[projectID] > 0 {
		b.localLeases[projectID]--
		b.leaseSpentLocked(projectID)
		return nil, false
	}

	if refill := b.leaseRefills[projectID]; refill != nil {
		return refill, false
	}

	refill := &leaseRefill{done: make(chan struct{})}
	b.leaseRefills[projectID] = refill
	return refill, true
}

func (b *Backpressure) finishLocalLeaseRefill(ctx context.Context, db store.DBTX, projectID string, refill *leaseRefill) error {
	granted, err := b.consumeLease(ctx, db, projectID)
	credit := 0
	if err == nil && granted > 1 {
		credit = granted - 1
	}
	b.endLeaseRefill(projectID, refill, credit, err)
	return err
}

// consumeLease takes a lease from the bucket on db and returns how many tokens
// it got.
func (b *Backpressure) consumeLease(ctx context.Context, db store.DBTX, projectID string) (granted int, err error) {
	return b.consumeTokens(ctx, db, projectID, b.localLeaseSize())
}

// consumeTokens takes up to n tokens from the bucket on db in one statement. A bucket
// that cannot give n is asked for a lease, and then for one token: explicit
// project buckets may be smaller than the default bucket, and useful capacity is
// not rejected just because the request is large. Only a throttle falls back: a
// database or context error would fail the smaller consume the same way.
func (b *Backpressure) consumeTokens(ctx context.Context, db store.DBTX, projectID string, n int) (granted int, err error) {
	granted = n
	err = b.tryConsumeNOnDB(ctx, db, projectID, n)
	if errors.Is(err, ErrEnqueueThrottled) && n > 1 {
		if size := b.localLeaseSize(); n > size {
			return b.consumeTokens(ctx, db, projectID, size)
		}
		granted = 1
		err = b.tryConsumeNOnDB(ctx, db, projectID, 1)
	}
	return granted, err
}

// endLeaseRefill adds credit to the lease and releases the callers waiting on
// the refill.
func (b *Backpressure) endLeaseRefill(projectID string, refill *leaseRefill, credit int, err error) {
	b.mu.Lock()
	b.creditLocked(projectID, credit)
	refill.err = err
	delete(b.leaseRefills, projectID)
	close(refill.done)
	b.mu.Unlock()
}

// takeLocal takes one token without a round trip. It reports false when the process holds
// none for the project, and the caller then consumes in its transaction, which refills.
// A controller that does not limit always has one.
func (b *Backpressure) takeLocal(projectID string) bool {
	if b == nil || !b.enabled || projectID == "" {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.localLeases[projectID] <= 0 {
		return false
	}
	b.localLeases[projectID]--
	b.leaseSpentLocked(projectID)
	return true
}

// giveLocal returns a token takeLocal gave to an enqueue that consumed nothing.
func (b *Backpressure) giveLocal(projectID string) {
	if b == nil || !b.enabled || projectID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.localLeases[projectID]++
}

func (b *Backpressure) localLeaseSize() int {
	leaseSize := b.cfg.LocalLeaseSize
	if b.cfg.DefaultMaxTokens > 0 && leaseSize > b.cfg.DefaultMaxTokens {
		leaseSize = b.cfg.DefaultMaxTokens
	}
	if leaseSize < 1 {
		leaseSize = 1
	}
	return leaseSize
}

const (
	// earnedSinceRefill is the whole tokens a bucket earned since its last refill.
	earnedSinceRefill = `GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (NOW() - bucket.last_refill_at)) * bucket.refill_per_sec))`
	// refilledBalance is the balance of a bucket with what it earned, up to its size.
	refilledBalance = `LEAST(bucket.max_tokens, bucket.tokens + ` + earnedSinceRefill + `)::int`
)

func (b *Backpressure) tryConsumeNOnDB(ctx context.Context, db store.DBTX, projectID string, n int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.Backpressure.TryConsume")
	defer span.End()

	// The bucket is refilled with the whole tokens earned since last_refill_at and then pays n. The
	// refill time moves on by the time those whole tokens took and not to now, so the part of a token
	// earned since then counts for the next take: many takes a second would each lose one otherwise,
	// and the project get less than its rate. A full bucket earns nothing, so it starts from now. The
	// tokens are numeric until the cap, because a bucket idle for weeks earns more than an integer holds.
	const sql = `
		INSERT INTO project_rate_limits AS bucket (project_id, tokens, max_tokens, refill_per_sec, last_refill_at, updated_at)
		SELECT $1::uuid, $2::int - $4::int, $2::int, $3::int, NOW(), NOW()
		WHERE $2::int >= $4::int
		ON CONFLICT (project_id) DO UPDATE SET
			tokens = ` + refilledBalance + ` - $4::int,
			last_refill_at = CASE
				WHEN bucket.tokens + ` + earnedSinceRefill + ` >= bucket.max_tokens THEN GREATEST(bucket.last_refill_at, NOW())
				WHEN ` + earnedSinceRefill + ` > 0
				THEN bucket.last_refill_at + make_interval(secs => (` + earnedSinceRefill + ` / bucket.refill_per_sec)::double precision)
				ELSE bucket.last_refill_at
			END,
			updated_at = NOW()
		WHERE ` + refilledBalance + ` >= $4::int
		RETURNING tokens, max_tokens, refill_per_sec`

	var tokens, maxTokens, refill int
	err := db.QueryRow(ctx, sql, projectID, b.cfg.DefaultMaxTokens, b.cfg.DefaultRefillPerSec, n).
		Scan(&tokens, &maxTokens, &refill)
	if errors.Is(err, pgx.ErrNoRows) {
		// The INSERT source WHERE evaluated false (n > default max) OR
		// the ON CONFLICT DO UPDATE WHERE evaluated false (bucket empty).
		// Estimate retry using the default refill rate; a richer estimate
		// would require a follow-up SELECT we intentionally avoid on the
		// throttled path.
		retryAfter := time.Second
		if b.cfg.DefaultRefillPerSec > 0 {
			retryAfter = time.Duration(float64(time.Second) * float64(n) / float64(b.cfg.DefaultRefillPerSec))
		}
		return &ThrottledError{ProjectID: projectID, RetryAfter: retryAfter}
	}
	if err != nil {
		return fmt.Errorf("backpressure consume: %w", err)
	}
	_ = tokens
	_ = maxTokens
	_ = refill
	return nil
}
