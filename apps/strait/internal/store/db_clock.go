package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// DatabaseTime reads the database clock. A job that deletes what is older than
// a window counts the window from here, so a process whose clock is off deletes
// nothing early.
func (q *Queries) DatabaseTime(ctx context.Context) (time.Time, error) {
	var now time.Time
	if err := q.db.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("database time: %w", err)
	}
	return now, nil
}

// processNow reads the clock of this process. Tests replace it to stand for a
// process whose clock is off.
var processNow = time.Now

// ProcessNow reads the clock of this process. A caller that has to guess,
// before a statement runs, how the database will judge a time reads it here, so
// a test that moves the clock of the process moves the guess too.
func ProcessNow() time.Time { return processNow() }

// UseProcessClockForTest makes the store read the clock of this process from
// now for the rest of the test, as a process whose clock is off does. Tests
// that use it must not run in parallel.
func UseProcessClockForTest(t interface{ Cleanup(fn func()) }, now func() time.Time) {
	was := processNow
	processNow = now
	t.Cleanup(func() { processNow = was })
}

// The database clock decides when a run is due or expired (DUR-Q1): the
// statements that write a due time add a delay to now(), so two processes with
// clocks that disagree still agree on it. A caller that computes a due time as
// time.Now().Add(delay) hands the store a time on its own clock, and the store
// takes the delay out of it: how far the time is from this process's now. A
// process clock that is an hour slow then moves neither the delay nor the due
// time.

// dueIn is how far from now the time t is, by the clock of this process.
func dueIn(t time.Time) time.Duration { return t.Sub(processNow()) }

// dueDelay is dueIn as an interval parameter.
func dueDelay(t time.Time) pgtype.Interval {
	return pgtype.Interval{Microseconds: dueIn(t).Microseconds(), Valid: true}
}

// dueDelayOf is dueDelay for the optional times of a move field or a run.
// It reads a nil time and a nil *time.Time as no due time, and a
// time.Duration as the delay itself, which no process clock touches.
func dueDelayOf(value any) (pgtype.Interval, error) {
	switch typed := value.(type) {
	case nil:
		return pgtype.Interval{}, nil
	case time.Duration:
		return pgtype.Interval{Microseconds: typed.Microseconds(), Valid: true}, nil
	case time.Time:
		return dueDelay(typed), nil
	case *time.Time:
		if typed == nil {
			return pgtype.Interval{}, nil
		}
		return dueDelay(*typed), nil
	case string:
		at, err := time.Parse(time.RFC3339Nano, typed)
		if err != nil {
			return pgtype.Interval{}, fmt.Errorf("due time %q: %w", typed, err)
		}
		return dueDelay(at), nil
	default:
		return pgtype.Interval{}, fmt.Errorf("due time: want a time, got %T", value)
	}
}

// expiryDelay is how long after the run's start the run expires: its expires_at
// less the later of its scheduled time and now. The statement adds it to the
// later of the stored scheduled time and the database clock, which is where the
// run's time to live starts.
func expiryDelay(expiresAt, scheduledAt *time.Time) pgtype.Interval {
	if expiresAt == nil {
		return pgtype.Interval{}
	}
	start := processNow()
	if scheduledAt != nil && scheduledAt.After(start) {
		start = *scheduledAt
	}
	return pgtype.Interval{Microseconds: expiresAt.Sub(start).Microseconds(), Valid: true}
}

// retryDelay is dueDelay for a run's optional retry time.
func retryDelay(nextRetryAt *time.Time) pgtype.Interval {
	if nextRetryAt == nil {
		return pgtype.Interval{}
	}
	return dueDelay(*nextRetryAt)
}
