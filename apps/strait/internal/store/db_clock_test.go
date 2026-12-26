package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDueDelayIgnoresTheProcessClockOffset: DUR-095. A due time computed from a
// process clock is turned into the delay it was computed with, so the delay is
// the same on a clock that is an hour behind or ahead.
func TestDueDelayIgnoresTheProcessClockOffset(t *testing.T) { //nolint:paralleltest // It replaces the process clock.
	const delay = 90 * time.Second
	for name, offset := range map[string]time.Duration{"on time": 0, "an hour behind": -time.Hour, "a day ahead": 24 * time.Hour} { //nolint:paralleltest // It replaces the process clock.
		t.Run(name, func(t *testing.T) {
			now := func() time.Time { return time.Now().Add(offset).Round(0) }
			was := processNow
			processNow = now
			t.Cleanup(func() { processNow = was })

			interval, err := dueDelayOf(now().Add(delay))
			require.NoError(t, err)
			assert.True(t, interval.Valid)
			assert.InDelta(t, delay.Microseconds(), interval.Microseconds, float64(time.Second.Microseconds()))

			pointer := now().Add(delay)
			interval, err = dueDelayOf(&pointer)
			require.NoError(t, err)
			assert.InDelta(t, delay.Microseconds(), interval.Microseconds, float64(time.Second.Microseconds()))

			interval, err = dueDelayOf(now().Add(delay).Format(time.RFC3339Nano))
			require.NoError(t, err)
			assert.InDelta(t, delay.Microseconds(), interval.Microseconds, float64(time.Second.Microseconds()))

			past, err := dueDelayOf(now().Add(-delay))
			require.NoError(t, err)
			assert.Negative(t, past.Microseconds, "a time already past stays past")

			interval, err = dueDelayOf(delay)
			require.NoError(t, err)
			assert.True(t, interval.Valid)
			assert.Equal(t, delay.Microseconds(), interval.Microseconds, "a delay is kept as it is, whatever the process clock says")
		})
	}
}

func TestDueDelayOfNoTimeIsNoDelay(t *testing.T) {
	t.Parallel()
	var none *time.Time
	for _, value := range []any{nil, none} {
		interval, err := dueDelayOf(value)
		require.NoError(t, err)
		assert.False(t, interval.Valid, "%T is no due time", value)
	}
	for _, value := range []any{42, "tomorrow", struct{}{}} {
		_, err := dueDelayOf(value)
		assert.Error(t, err, "%v is not a time", value)
	}
}

// TestExpiryDelayStartsAtTheLaterOfScheduledAndNow: a run's time to live counts
// from its scheduled time when that is ahead and from now otherwise.
func TestExpiryDelayStartsAtTheLaterOfScheduledAndNow(t *testing.T) { //nolint:paralleltest // It replaces the process clock.
	const ttl = 10 * time.Minute
	now := time.Now().Add(-time.Hour).Round(0)
	was := processNow
	processNow = func() time.Time { return now }
	t.Cleanup(func() { processNow = was })

	expires := now.Add(ttl)
	assert.Equal(t, ttl.Microseconds(), expiryDelay(&expires, nil).Microseconds)

	ahead := now.Add(30 * time.Minute)
	aheadExpires := ahead.Add(ttl)
	assert.Equal(t, ttl.Microseconds(), expiryDelay(&aheadExpires, &ahead).Microseconds)

	behind := now.Add(-time.Minute)
	assert.Equal(t, ttl.Microseconds(), expiryDelay(&expires, &behind).Microseconds)

	assert.False(t, expiryDelay(nil, &ahead).Valid)
	assert.False(t, retryDelay(nil).Valid)
}
