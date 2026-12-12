package testutil

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// RoundTrips is a pgx tracer that counts what a pool sends to the server, one per
// round trip: a statement, a batch or a copy. BEGIN, SAVEPOINT, RELEASE and
// COMMIT are statements. pgx also prepares a statement once per connection; that
// trip is not counted. The zero value counts every statement.
type RoundTrips struct {
	// LockStatement, when set, also measures how long a transaction runs on after
	// its first statement that contains this text, until it commits or rolls back.
	// For a statement that takes a row lock, that is how long the lock is held.
	LockStatement string
	// ScopedOnly counts only the statements run under a context from Scope, so
	// that background writers on the same pool are left out.
	ScopedOnly bool

	mu    sync.Mutex
	trips int64
	// statements counts every statement sent, those queued in a batch included,
	// and setConfigs those that call set_config.
	statements int64
	setConfigs int64
	commits    int64
	// locked holds the connections whose transaction ran LockStatement.
	locked    map[*pgx.Conn]time.Time
	lockTrips int64
	lockTime  time.Duration
}

var (
	_ pgx.QueryTracer    = (*RoundTrips)(nil)
	_ pgx.BatchTracer    = (*RoundTrips)(nil)
	_ pgx.CopyFromTracer = (*RoundTrips)(nil)
)

type (
	roundTripScopeKey     struct{}
	roundTripStatementKey struct{}
)

// Scope marks ctx for a counter with ScopedOnly set.
func (r *RoundTrips) Scope(ctx context.Context) context.Context {
	return context.WithValue(ctx, roundTripScopeKey{}, r)
}

// Reset forgets what was counted.
func (r *RoundTrips) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trips, r.lockTrips, r.lockTime, r.locked = 0, 0, 0, nil
	r.statements, r.setConfigs, r.commits = 0, 0, 0
}

// Statements returns the statements counted since the last Reset: one per
// statement of a batch, so a batch of four is four statements and one round
// trip.
func (r *RoundTrips) Statements() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.statements
}

// Commits returns how many of the counted statements are a COMMIT, which is how
// many transactions committed.
func (r *RoundTrips) Commits() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.commits
}

// SetConfigs returns how many of the counted statements call set_config.
func (r *RoundTrips) SetConfigs() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.setConfigs
}

// Count returns the round trips counted since the last Reset.
func (r *RoundTrips) Count() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.trips
}

// Locked returns what finished transactions did after LockStatement: the round
// trips they made while they held the lock, the commit included, and how long
// they held it.
func (r *RoundTrips) Locked() (trips int64, held time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lockTrips, r.lockTime
}

// Report adds rt/op to a benchmark that ran ops operations, and with
// LockStatement set also lock-rt/op and lock-ms/op.
func (r *RoundTrips) Report(b *testing.B, ops int) {
	b.Helper()
	if ops <= 0 {
		return
	}
	b.ReportMetric(float64(r.Count())/float64(ops), "rt/op")
	b.ReportMetric(float64(r.Statements())/float64(ops), "stmt/op")
	b.ReportMetric(float64(r.SetConfigs())/float64(ops), "set_config/op")
	b.ReportMetric(float64(r.Commits())/float64(ops), "commit/op")
	if r.LockStatement == "" {
		return
	}
	trips, held := r.Locked()
	b.ReportMetric(float64(trips)/float64(ops), "lock-rt/op")
	b.ReportMetric(float64(held.Microseconds())/1000/float64(ops), "lock-ms/op")
}

// TraceQueryStart implements pgx.QueryTracer.
func (r *RoundTrips) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !r.counts(ctx) {
		return ctx
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trips++
	r.countStatement(data.SQL)
	if _, held := r.locked[conn]; held {
		r.lockTrips++
	}
	return context.WithValue(ctx, roundTripStatementKey{}, data.SQL)
}

// TraceQueryEnd implements pgx.QueryTracer.
func (r *RoundTrips) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, _ pgx.TraceQueryEndData) {
	statement, ok := ctx.Value(roundTripStatementKey{}).(string)
	if !ok || r.LockStatement == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.followLock(conn, statement)
}

// TraceBatchStart implements pgx.BatchTracer: a batch is one round trip however
// many statements it queues.
func (r *RoundTrips) TraceBatchStart(ctx context.Context, conn *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	r.countOne(ctx, conn)
	return ctx
}

// TraceBatchQuery implements pgx.BatchTracer.
func (r *RoundTrips) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	if !r.counts(ctx) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.countStatement(data.SQL)
	if r.LockStatement != "" {
		r.followLock(conn, data.SQL)
	}
}

// TraceBatchEnd implements pgx.BatchTracer.
func (r *RoundTrips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// TraceCopyFromStart implements pgx.CopyFromTracer.
func (r *RoundTrips) TraceCopyFromStart(ctx context.Context, conn *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	r.countOne(ctx, conn)
	return ctx
}

// TraceCopyFromEnd implements pgx.CopyFromTracer.
func (r *RoundTrips) TraceCopyFromEnd(context.Context, *pgx.Conn, pgx.TraceCopyFromEndData) {}

// followLock notes that conn took the lock or ended the transaction that held it.
func (r *RoundTrips) followLock(conn *pgx.Conn, statement string) {
	since, held := r.locked[conn]
	switch {
	case held && (statement == "commit" || statement == "rollback"):
		r.lockTime += time.Since(since)
		delete(r.locked, conn)
	case !held && strings.Contains(statement, r.LockStatement):
		if r.locked == nil {
			r.locked = map[*pgx.Conn]time.Time{}
		}
		r.locked[conn] = time.Now()
	}
}

func (r *RoundTrips) countStatement(sql string) {
	r.statements++
	if strings.EqualFold(strings.TrimSpace(sql), "commit") {
		r.commits++
	}
	if strings.Contains(sql, "set_config(") {
		r.setConfigs++
	}
}

func (r *RoundTrips) counts(ctx context.Context) bool {
	if !r.ScopedOnly {
		return true
	}
	scoped, _ := ctx.Value(roundTripScopeKey{}).(*RoundTrips)
	return scoped == r
}

func (r *RoundTrips) countOne(ctx context.Context, conn *pgx.Conn) {
	if !r.counts(ctx) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trips++
	if _, held := r.locked[conn]; held {
		r.lockTrips++
	}
}
