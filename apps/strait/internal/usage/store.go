package usage

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DBTX is the part of pgx the Postgres meter sink needs. A pool, a connection, and a
// transaction all satisfy it. Record and Check run in the caller's transaction so a meter
// and the row it counts commit or roll back together (USE-007).
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// DailyAmount is a project's total of one meter on one day.
type DailyAmount = domain.UsageDailyAmount

// Store is the meter sink seam: where per-day meter totals live. The Postgres adapter is
// the source of truth (USE-Q12). MemoryStore is the fake.
type Store interface {
	// Lock serializes the check and the write for key until the transaction ends. It is
	// held only for a project and meter that have a limit, so unlimited projects never
	// queue behind it.
	Lock(ctx context.Context, tx DBTX, key string) error
	// Used sums meter for the project over the days in [from, to).
	Used(ctx context.Context, tx DBTX, projectID string, meter Meter, from, to time.Time) (int64, error)
	// Add adds amount to the project's total for meter on day. amount is positive.
	Add(ctx context.Context, tx DBTX, projectID string, meter Meter, day time.Time, amount int64) error
	// Daily returns the project's rows with day in [from, to), oldest first.
	Daily(ctx context.Context, tx DBTX, projectID string, from, to time.Time) ([]DailyAmount, error)
	// LimitReached publishes that the project used up a limit. window names the period,
	// and is empty for a limit that has none.
	LimitReached(ctx context.Context, tx DBTX, projectID string, key LimitKey, window string, limit int64) error
}

// PGStore is the Postgres adapter. A meter's committed total is its usage_daily rows plus
// what leases have not flushed yet; Used and Daily read both, so they are exact. usage_daily
// alone is behind by at most one flush, or by a lease's lifetime after a node dies.
type PGStore struct{}

var _ Store = PGStore{}

// Lock takes a transaction-scoped advisory lock on key.
func (PGStore) Lock(ctx context.Context, tx DBTX, key string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key); err != nil {
		return fmt.Errorf("lock usage %q: %w", key, err)
	}
	return nil
}

// Used returns the meter's committed total over the days in [from, to).
func (PGStore) Used(ctx context.Context, tx DBTX, projectID string, meter Meter, from, to time.Time) (int64, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, fmt.Errorf("sum usage: %w", err)
	}
	committed, err := store.New(tx).UsageCommitted(ctx, scope, meter, []time.Time{from.UTC()}, []time.Time{to.UTC()})
	if err != nil {
		return 0, fmt.Errorf("sum usage: %w", err)
	}
	return committed[0].Used, nil
}

// Add adds amount to the day's usage_daily row and publishes the change in tx.
func (PGStore) Add(ctx context.Context, tx DBTX, projectID string, meter Meter, day time.Time, amount int64) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("add usage: %w", err)
	}
	return store.New(tx).AddUsageMeter(ctx, scope, meter, day, amount)
}

// LimitReached publishes the event in tx.
func (PGStore) LimitReached(ctx context.Context, tx DBTX, projectID string, key LimitKey, window string, limit int64) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("announce usage limit: %w", err)
	}
	return store.New(tx).AnnounceUsageLimitReached(ctx, scope, key, window, limit)
}

// Daily lists the project's committed totals per day and meter in [from, to).
func (PGStore) Daily(ctx context.Context, tx DBTX, projectID string, from, to time.Time) ([]DailyAmount, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, fmt.Errorf("list usage: %w", err)
	}
	rows, err := store.New(tx).ListUsageDaily(ctx, scope, from.UTC(), to.UTC())
	if err != nil {
		return nil, err
	}
	for i := range rows {
		rows[i].Day = Day(rows[i].Day)
	}
	return rows, nil
}

// MemoryStore is the in-memory meter sink for tests and for modules that need a fake. It
// ignores the transaction, so it proves counting rules but not rollback or lock
// behavior: those are covered against Postgres.
type MemoryStore struct {
	mu   sync.Mutex
	rows map[memoryKey]int64
	// Err, when set, is returned by every method. Tests use it to simulate a down store.
	err error
	// failAdd, when set, is returned only by Add.
	failAdd error
	// reached lists the limits announced, as "project key window".
	reached []string
}

type memoryKey struct {
	project string
	day     time.Time
	meter   Meter
}

var _ Store = (*MemoryStore)(nil)

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{rows: make(map[memoryKey]int64)}
}

// FailWith makes every call return err. Pass nil to heal the store.
func (m *MemoryStore) FailWith(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

// FailAddWith makes only Add return err. Pass nil to heal it.
func (m *MemoryStore) FailAddWith(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failAdd = err
}

// Lock does nothing: the fake has no transactions.
func (m *MemoryStore) Lock(context.Context, DBTX, string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

// Used sums the rows in [from, to).
func (m *MemoryStore) Used(_ context.Context, _ DBTX, projectID string, meter Meter, from, to time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return 0, m.err
	}
	var sum int64
	for k, v := range m.rows {
		if k.project == projectID && k.meter == meter && !k.day.Before(from.UTC()) && k.day.Before(to.UTC()) {
			sum = saturatingAdd(sum, v)
		}
	}
	return sum, nil
}

// Add adds to the day's row.
func (m *MemoryStore) Add(_ context.Context, _ DBTX, projectID string, meter Meter, day time.Time, amount int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	if m.failAdd != nil {
		return m.failAdd
	}
	key := memoryKey{project: projectID, day: Day(day), meter: meter}
	m.rows[key] = saturatingAdd(m.rows[key], amount)
	return nil
}

// LimitReached remembers the announcement.
func (m *MemoryStore) LimitReached(_ context.Context, _ DBTX, projectID string, key LimitKey, window string, _ int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.reached = append(m.reached, projectID+" "+string(key)+" "+window)
	return nil
}

// Daily lists rows in [from, to), oldest first.
func (m *MemoryStore) Daily(_ context.Context, _ DBTX, projectID string, from, to time.Time) ([]DailyAmount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	var out []DailyAmount
	for k, v := range m.rows {
		if k.project == projectID && !k.day.Before(from.UTC()) && k.day.Before(to.UTC()) {
			out = append(out, DailyAmount{Day: k.day, Meter: k.meter, Amount: v})
		}
	}
	sortDaily(out)
	return out, nil
}

func sortDaily(rows []DailyAmount) {
	slices.SortFunc(rows, func(a, b DailyAmount) int {
		if c := a.Day.Compare(b.Day); c != 0 {
			return c
		}
		return strings.Compare(string(a.Meter), string(b.Meter))
	})
}

// saturatingAdd adds two non-negative amounts and stops at the largest int64
// instead of wrapping to a negative number.
func saturatingAdd(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
