package scheduler

import (
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// DUR-097: a daily schedule at a local time that exists on both sides of a
// DST change fires exactly once per local date, at that local time, across
// both the spring-forward and the fall-back change.
func TestDUR097_DailyScheduleKeepsLocalTimeAcrossDST(t *testing.T) {
	t.Parallel()

	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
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
