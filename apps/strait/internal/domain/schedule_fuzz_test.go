package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// zoneWithoutSchedule are expressions the cron library panics on: a time zone
// prefix that no space follows.
var zoneWithoutSchedule = []string{
	"TZ=UTC",
	"CRON_TZ=Europe/Paris",
	"TZ=",
	"TZ=UTC\t0\t0\t*\t*",
}

func TestScheduleParsersRefuseAZoneWithNoSchedule_TOOL101(t *testing.T) {
	t.Parallel()
	for _, expr := range zoneWithoutSchedule {
		t.Run("TOOL-101 "+expr, func(t *testing.T) {
			t.Parallel()
			require.NotPanics(t, func() {
				require.Error(t, CheckScheduleInterval(expr, time.Hour))
				_, err := ExecutionWindowOpensAt(expr, "", time.Unix(0, 0))
				assert.Error(t, err)
			})
		})
	}
}

// FuzzTOOL102Schedule gives the cron checks of the domain any text, zone and
// instant a tenant can send.
func FuzzTOOL102Schedule(f *testing.F) {
	for _, expr := range append([]string{
		"* * * * *", "*/5 * * * *", "0 0 31 2 *", "@hourly", "@every 1s", "@every -1h",
		"CRON_TZ=Europe/Paris 0 9 * * MON-FRI", "TZ=Nowhere/Zone * * * * *",
		"0-59/2 0-23 1-31 1-12 0-6", "*/0 * * * *", "", " ",
	}, zoneWithoutSchedule...) {
		f.Add(expr, "UTC", int64(0))
	}
	f.Add("30 2 * * *", "America/New_York", int64(1_741_500_000))

	f.Fuzz(func(t *testing.T, expr, zone string, unix int64) {
		_ = CheckScheduleInterval(expr, time.Hour)

		from := time.Unix(unix%(1<<34), 0)
		opens, err := ExecutionWindowOpensAt(expr, zone, from)
		if err == nil {
			assert.False(t, opens.Before(from), "window of %q in %q opens before %v", expr, zone, from)
		}
	})
}

func TestCheckCron_TOOL104(t *testing.T) {
	t.Parallel()
	require.NoError(t, CheckCron("0 9 * * *", "Europe/Paris"))
	require.NoError(t, CheckCron("CRON_TZ=Europe/Paris 0 9 * * *", ""))
	require.ErrorIs(t, CheckCron("0 9 * * *", "Nowhere/Zone"), ErrCronTimezone)
	require.ErrorIs(t, CheckCron("nine o'clock", ""), ErrCronExpression)
	// TOOL-104: two zones would leave a schedule that never fires.
	require.ErrorIs(t, CheckCron("CRON_TZ=UTC 0 9 * * *", "Europe/Paris"), ErrCronExpression)
}
