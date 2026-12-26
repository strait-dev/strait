//go:build loadtest

package loadtest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// LOAD-004: a tenant with no run started is starved, and the slowest tenant's p99 is judged
// against three times the median, never less than three times the floor.
func TestLOAD004_EvaluateFairness(t *testing.T) {
	t.Parallel()
	ms := func(v ...int) []time.Duration {
		out := make([]time.Duration, len(v))
		for i, n := range v {
			out[i] = time.Duration(n) * time.Millisecond
		}
		return out
	}
	fair := map[string]*TenantStarts{
		"a": {Created: 2, Latencies: ms(100, 200)},
		"b": {Created: 2, Latencies: ms(150, 250)},
		"c": {Created: 2, Latencies: ms(100, 600)},
	}
	report := EvaluateFairness(fair, 3, 10*time.Millisecond)
	assert.True(t, report.Fair(), "%+v", report)
	assert.Equal(t, 250*time.Millisecond, report.MedianP99)
	assert.Equal(t, "c", report.Slowest)

	fair["c"].Latencies = ms(100, 800)
	assert.False(t, EvaluateFairness(fair, 3, 10*time.Millisecond).Fair(), "800 ms is over 3 times 250 ms")
	assert.True(t, EvaluateFairness(fair, 3, 300*time.Millisecond).Fair(), "the floor raises the bound to 900 ms")

	fair["d"] = &TenantStarts{Created: 3, NotStarted: 3}
	starved := EvaluateFairness(fair, 3, 300*time.Millisecond)
	assert.Equal(t, []string{"d"}, starved.Starved)
	assert.Equal(t, 3, starved.NotStarted)
	assert.False(t, starved.Fair())
}
