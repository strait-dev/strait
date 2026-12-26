package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// REST-588: a schedule that was just written shows the next time of its expression, never the moment of the write.
func TestREST588_FirstFireFrom(t *testing.T) {
	t.Parallel()
	written := time.Date(2026, time.June, 1, 9, 30, 12, 345, time.UTC)
	nine := time.Date(2026, time.June, 2, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, cron, timezone string
		from, want           time.Time
	}{
		{"the moment of a write", "0 9 * * *", "", written, nine},
		{"a time of the expression stays", "0 9 * * *", "", nine, nine},
		{"in its time zone", "0 9 * * *", "America/New_York", written, time.Date(2026, time.June, 1, 13, 0, 0, 0, time.UTC)},
		{"no time left", "0 0 30 2 *", "", written, ScheduleNever},
		{"paused", "0 9 * * *", "", ScheduleNever, ScheduleNever},
		{"an expression that cannot be read", "nonsense", "", written, written},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, firstFireFrom(tc.cron, tc.timezone, tc.from))
		})
	}
}
