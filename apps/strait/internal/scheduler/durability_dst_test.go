package scheduler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// DUR-097: a daily schedule at a local time that exists on both sides of a
// DST change fires exactly once per local date, at that local time, across
// both the spring-forward and the fall-back change.
func TestDUR097_DailyScheduleKeepsLocalTimeAcrossDST(t *testing.T) {
	t.Parallel()

	parser := newTrigDSTParser()
	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	cases := []struct {
		name  string
		start time.Time
		days  int
	}{
		{"spring forward", time.Date(2027, 3, 11, 0, 0, 0, 0, loc), 6},
		{"fall back", time.Date(2027, 11, 4, 0, 0, 0, 0, loc), 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			schedule, err := parser.Parse("CRON_TZ=America/New_York 0 9 * * *")
			require.NoError(t, err)

			end := tc.start.AddDate(0, 0, tc.days)
			seen := map[string]int{}
			for next := schedule.Next(tc.start); next.Before(end); next = schedule.Next(next) {
				local := next.In(loc)
				assert.Equal(t, 9, local.Hour(), "fires at 09:00 local on %s", local.Format("2006-01-02"))
				assert.Equal(t, 0, local.Minute())
				seen[local.Format("2006-01-02")]++
			}
			require.Len(t, seen, tc.days, "one local date per day in the window")
			for day, fires := range seen {
				assert.Equal(t, 1, fires, "exactly one fire on %s", day)
			}
		})
	}
}

// DUR-097: a local time that the clock repeats fires once, at its first pass,
// and a local time that the clock skips fires right after the gap.
func TestDUR097_RepeatedAndSkippedLocalTimes(t *testing.T) {
	t.Parallel()

	schedule, err := newTrigDSTParser().Parse("CRON_TZ=America/New_York 30 1,2 * * *")
	require.NoError(t, err)

	cases := []struct {
		name string
		from time.Time
		want []time.Time
	}{
		{
			name: "DUR-097 the repeated 01:30 fires once",
			from: time.Date(2027, 11, 7, 4, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2027, 11, 7, 5, 30, 0, 0, time.UTC), // 01:30 EDT
				time.Date(2027, 11, 7, 7, 30, 0, 0, time.UTC), // 02:30 EST
				time.Date(2027, 11, 8, 6, 30, 0, 0, time.UTC),
			},
		},
		{
			name: "DUR-097 the skipped 02:30 fires at 03:00",
			from: time.Date(2027, 3, 14, 5, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2027, 3, 14, 6, 30, 0, 0, time.UTC), // 01:30 EST
				time.Date(2027, 3, 14, 7, 0, 0, 0, time.UTC),  // 03:00 EDT
				time.Date(2027, 3, 15, 5, 30, 0, 0, time.UTC),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			at := tc.from
			for _, want := range tc.want {
				at = schedule.Next(at)
				require.True(t, want.Equal(at), "got %s want %s", at.UTC(), want)
			}
		})
	}
}
