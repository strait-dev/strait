package domain

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTRIG004_MinimumScheduleInterval(t *testing.T) {
	t.Parallel()

	minimum := time.Duration(DefaultMinScheduleIntervalSecs) * time.Second

	t.Run("TRIG-004 the default minimum is 60 seconds", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 60, DefaultMinScheduleIntervalSecs)
	})

	t.Run("TRIG-004 every-second forms are refused", func(t *testing.T) {
		t.Parallel()
		for _, expr := range []string{"@every 1s", "@every 30s", "@every 59s", "CRON_TZ=UTC @every 1s"} {
			require.ErrorIs(t, CheckScheduleInterval(expr, minimum), ErrScheduleTooFrequent, expr)
		}
		require.Error(t, CheckScheduleInterval("* * * * * *", minimum), "a seconds field is not accepted")
	})

	t.Run("TRIG-004 one minute forms pass the default", func(t *testing.T) {
		t.Parallel()
		for _, expr := range []string{"* * * * *", "@every 1m", "@hourly", "CRON_TZ=America/New_York */1 * * * *"} {
			require.NoError(t, CheckScheduleInterval(expr, minimum), expr)
		}
	})

	t.Run("TRIG-004 a larger minimum is applied to the closest two fire times", func(t *testing.T) {
		t.Parallel()
		fiveMinutes := 5 * time.Minute
		for _, expr := range []string{"* * * * *", "*/4 * * * *", "0,2 9 * * *", "0,58 * * * *", "0,59 0,23 * * *"} {
			require.ErrorIs(t, CheckScheduleInterval(expr, fiveMinutes), ErrScheduleTooFrequent, expr)
		}
		for _, expr := range []string{"*/5 * * * *", "0 * * * *", "30 9 * * 1", "0 0 29 2 *", "0 0 30 2 *"} {
			require.NoError(t, CheckScheduleInterval(expr, fiveMinutes), expr)
		}
	})

	t.Run("TRIG-004 the gap across midnight counts only when two days in a row fire", func(t *testing.T) {
		t.Parallel()
		// 23:59 and 00:00 are one minute apart, but only on consecutive days.
		require.NoError(t, CheckScheduleInterval("0 0 * * 1,3", 2*time.Minute))
		require.ErrorIs(t, CheckScheduleInterval("59 23 * * 1,2", 25*time.Hour), ErrScheduleTooFrequent)
		require.NoError(t, CheckScheduleInterval("59 23 * * 1,3", 25*time.Hour))
	})

	t.Run("TRIG-004 hostile input is parsed quickly", func(t *testing.T) {
		t.Parallel()
		hostile := []string{
			strings.Repeat("1,", 20000) + "1 * * * *",
			strings.Repeat("*", 10000),
			"*/1,*/1,*/1 */1 */1 */1 */1",
			"@every 1ns",
			"",
		}
		start := time.Now()
		for _, expr := range hostile {
			_ = CheckScheduleInterval(expr, time.Hour)
		}
		assert.Less(t, time.Since(start), 5*time.Second)
	})
}

func TestTRIG049_ExecutionWindowOpensAt(t *testing.T) {
	t.Parallel()
	noon := time.Date(2026, time.June, 1, 12, 30, 15, 0, time.UTC)

	t.Run("TRIG-049 an open window returns the instant itself", func(t *testing.T) {
		t.Parallel()
		got, err := ExecutionWindowOpensAt("* 12 * * *", "", noon)
		require.NoError(t, err)
		assert.Equal(t, noon, got)
	})

	t.Run("TRIG-049 a closed window returns the next opening", func(t *testing.T) {
		t.Parallel()
		got, err := ExecutionWindowOpensAt("* 22-23 * * *", "UTC", noon)
		require.NoError(t, err)
		assert.True(t, got.Equal(time.Date(2026, time.June, 1, 22, 0, 0, 0, time.UTC)), got)
	})

	t.Run("TRIG-049 a window that never opens is an error", func(t *testing.T) {
		t.Parallel()
		_, err := ExecutionWindowOpensAt("* * 30 2 *", "UTC", noon)
		require.ErrorIs(t, err, ErrWindowNeverOpens)
	})
}

func TestTRIG050_ExecutionWindowAcrossDST(t *testing.T) {
	t.Parallel()
	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	opensAt := func(t *testing.T, expr string, from time.Time) time.Time {
		t.Helper()
		got, err := ExecutionWindowOpensAt(expr, "America/New_York", from)
		require.NoError(t, err)
		return got.UTC()
	}

	t.Run("TRIG-050 the window opens at the same local time on both sides of a change", func(t *testing.T) {
		t.Parallel()
		// 09:00 New York is 14:00 UTC in winter and 13:00 UTC in summer.
		before := opensAt(t, "* 9 * * *", time.Date(2026, time.March, 6, 15, 0, 0, 0, time.UTC))
		after := opensAt(t, "* 9 * * *", time.Date(2026, time.March, 8, 15, 0, 0, 0, time.UTC))
		assert.Equal(t, time.Date(2026, time.March, 7, 14, 0, 0, 0, time.UTC), before)
		assert.Equal(t, time.Date(2026, time.March, 9, 13, 0, 0, 0, time.UTC), after)
	})

	t.Run("TRIG-050 a window inside the skipped hour stays closed that day", func(t *testing.T) {
		t.Parallel()
		got := opensAt(t, "* 2 * * *", time.Date(2026, time.March, 8, 5, 0, 0, 0, time.UTC))
		assert.Equal(t, "2026-03-09 02:00", got.In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-050 a window that starts in the skipped hour opens when the clock resumes", func(t *testing.T) {
		t.Parallel()
		got := opensAt(t, "* 2-4 * * *", time.Date(2026, time.March, 8, 6, 0, 0, 0, time.UTC))
		assert.Equal(t, time.Date(2026, time.March, 8, 7, 0, 0, 0, time.UTC), got, "03:00 EDT")
	})

	t.Run("TRIG-050 a repeated hour is open both times", func(t *testing.T) {
		t.Parallel()
		firstPass := time.Date(2026, time.November, 1, 5, 20, 0, 0, time.UTC)  // 01:20 EDT
		secondPass := time.Date(2026, time.November, 1, 6, 20, 0, 0, time.UTC) // 01:20 EST
		assert.Equal(t, firstPass, opensAt(t, "* 1 * * *", firstPass))
		assert.Equal(t, secondPass, opensAt(t, "* 1 * * *", secondPass))
	})

	t.Run("TRIG-050 a window closed in the first pass reopens in the second", func(t *testing.T) {
		t.Parallel()
		from := time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC) // 01:30 EDT
		got := opensAt(t, "0-15 1 * * *", from)
		assert.Equal(t, time.Date(2026, time.November, 1, 6, 0, 0, 0, time.UTC), got, "01:00 EST")
	})
}
