//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSnoozeWakesByTheDatabaseClock pins DUR-095 for a snoozed run's wake time
// when the run's expiry is what ends the wait. The expiry is a time the
// database stamped, so a process whose clock is off cannot compare it with a
// wake time of its own; the move caps the wake time at the expiry in SQL.
func TestSnoozeWakesByTheDatabaseClock(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	const tolerance = 5 * time.Second

	for name, tc := range map[string]struct {
		processSkew time.Duration
		expiresIn   *time.Duration
		wakeIn      time.Duration
		want        time.Duration
	}{
		"DUR-095 a start deadline that falls first wakes the run when the process clock is an hour behind": {
			processSkew: -time.Hour, expiresIn: new(time.Minute), wakeIn: 10 * time.Minute, want: time.Minute,
		},
		"DUR-095 a start deadline that falls first wakes the run when the process clock is an hour ahead": {
			processSkew: time.Hour, expiresIn: new(time.Minute), wakeIn: 10 * time.Minute, want: time.Minute,
		},
		"DUR-095 a start deadline after the wake time changes nothing when the process clock is behind": {
			processSkew: -time.Hour, expiresIn: new(30 * time.Minute), wakeIn: 5 * time.Minute, want: 5 * time.Minute,
		},
		"DUR-095 a passed start deadline changes nothing when the process clock is ahead": {
			processSkew: time.Hour, expiresIn: new(-time.Minute), wakeIn: 5 * time.Minute, want: 5 * time.Minute,
		},
		"DUR-095 a run with no start deadline wakes at the wake time": {
			processSkew: -time.Hour, wakeIn: 5 * time.Minute, want: 5 * time.Minute,
		},
	} {
		t.Run(name, func(t *testing.T) {
			mustClean(t, ctx)
			skewed := tc.processSkew
			store.UseProcessClockForTest(t, func() time.Time { return time.Now().Add(skewed).Round(0) })
			run, _ := batchRun(t, ctx, q, testutil.ID("project-clock-snooze"))
			if tc.expiresIn != nil {
				_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET expires_at = now() + make_interval(secs => $2) WHERE id = $1`,
					run.ID, tc.expiresIn.Seconds())
				require.NoError(t, err)
			}

			require.NoError(t, q.SnoozeRunWithLock(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, map[string]any{
				"error": "snoozed", "started_at": nil, "finished_at": nil,
				"next_retry_at":            new(time.Now().Add(skewed).Add(tc.wakeIn)),
				"next_retry_before_expiry": true,
			}))

			var secs float64
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT EXTRACT(EPOCH FROM (next_retry_at - now()))::float8 FROM runs WHERE id = $1`, run.ID).Scan(&secs))
			assert.InDelta(t, tc.want.Seconds(), secs, tolerance.Seconds())
		})
	}
}
