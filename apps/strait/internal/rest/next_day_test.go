package rest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// LIMITS-B8: a refusal at the daily cost budget says how long the budget day still runs, in the
// project's timezone and on days that are not 24 hours long.
func TestSecondsToNextDay(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, now, timezone string
		want                time.Duration
	}{
		{name: "no timezone is UTC", now: "2026-03-10T22:00:00Z", timezone: "", want: 2 * time.Hour},
		{name: "the project's midnight", now: "2026-03-10T22:00:00Z", timezone: "Asia/Tokyo", want: 17 * time.Hour},
		{name: "exactly midnight is a whole day away", now: "2026-03-10T00:00:00Z", timezone: "UTC", want: 24 * time.Hour},
		{name: "a day of 23 hours", now: "2026-03-08T05:00:00Z", timezone: "America/New_York", want: 23 * time.Hour},
		{name: "a day of 25 hours", now: "2026-11-01T04:00:00Z", timezone: "America/New_York", want: 25 * time.Hour},
		{name: "part of a second rounds up", now: "2026-03-10T23:59:59.9Z", timezone: "UTC", want: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now, err := time.Parse(time.RFC3339Nano, tc.now)
			require.NoError(t, err)

			assert.Equal(t, int(tc.want.Seconds()), secondsToNextDay(now, tc.timezone))
		})
	}
}
