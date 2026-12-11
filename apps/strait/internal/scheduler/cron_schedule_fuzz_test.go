package scheduler

import (
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL103CronSchedule holds the scheduler to what the API accepts: every
// expression and zone domain.CheckCron passes is one the scheduler can fire, and
// no text panics it.
func FuzzTOOL103CronSchedule(f *testing.F) {
	for _, expr := range []string{
		"*/5 * * * *", "0 12 * * MON-FRI", "30 2 * * *", "0 0 31 2 *", "@daily", "@every 1s",
		"", "not a cron", "* * * * * *", "TZ=UTC", "CRON_TZ=Europe/Paris 0 9 * * *", "TZ=UTC\t0\t0\t*\t*",
	} {
		for _, zone := range []string{"", "UTC", "America/New_York", "Nowhere/Zone"} {
			f.Add(expr, zone)
		}
	}

	f.Fuzz(func(t *testing.T, expr, zone string) {
		var accepted bool
		require.NotPanics(t, func() { accepted = expr != "" && domain.CheckCron(expr, zone) == nil })
		schedule := parseCronScheduleUncached(expr, zone)
		if !accepted {
			return
		}
		require.NotNil(t, schedule, "accepted %q in %q, which never fires", expr, zone)
		from := time.Date(2026, time.March, 8, 0, 0, 0, 0, time.UTC)
		if next := schedule.Next(from); !next.IsZero() {
			assert.True(t, next.After(from), "%q in %q fires at %v, not after %v", expr, zone, next, from)
		}
	})
}
