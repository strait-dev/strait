package usage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A budget's day is the calendar day of its timezone, also where the clocks skip or repeat
// midnight: every instant is inside its own window, and the window is named after its day.
// A budget's breach event and threshold alerts are sent once per name.
func TestBudgetWindow_USE062(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ zone, day string }{
		{"America/Santiago", "2026-09-06"}, // midnight does not exist
		{"Africa/Cairo", "2026-04-24"},     // midnight does not exist
		{"America/Havana", "2026-03-08"},   // midnight does not exist
		{"Asia/Beirut", "2026-03-29"},      // midnight does not exist
		{"America/Havana", "2026-11-01"},   // midnight happens twice
		{"America/Santiago", "2026-04-05"}, // the last hour of the day before happens twice
		{"America/Asuncion", "2017-10-01"}, // the first instant of the month is 01:00
		{"America/New_York", "2026-03-08"},
		{"Pacific/Auckland", "2026-09-27"},
		{"UTC", "2026-03-01"},
	} {
		t.Run("USE-062 "+tc.zone+" "+tc.day, func(t *testing.T) {
			t.Parallel()
			loc, err := time.LoadLocation(tc.zone)
			require.NoError(t, err)
			noon, err := time.ParseInLocation(time.DateOnly+" 15:04", tc.day+" 12:00", loc)
			require.NoError(t, err)

			var before costWindow
			for now := noon.Add(-36 * time.Hour); now.Before(noon.Add(36 * time.Hour)); now = now.Add(10 * time.Minute) {
				day, err := budgetWindow(domain.CostPeriodDay, tc.zone, now)
				require.NoError(t, err)
				require.Equal(t, now.Format(time.DateOnly), day.Key)
				require.False(t, now.Before(day.From) || !now.Before(day.To), "%s is outside its day %s to %s", now, day.From, day.To)
				if before.Key != "" && before.Key != day.Key {
					assert.True(t, before.To.Equal(day.From), "the day %s ends at %s and the next starts at %s", before.Key, before.To, day.From)
				}
				before = day

				month, err := budgetWindow(domain.CostPeriodMonth, tc.zone, now)
				require.NoError(t, err)
				require.Equal(t, now.Format("2006-01"), month.Key)
				require.False(t, now.Before(month.From) || !now.Before(month.To), "%s is outside its month %s to %s", now, month.From, month.To)
			}
		})
	}
}
