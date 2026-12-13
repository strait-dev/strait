package telemetry

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An audit entry that was dropped is lost for good, so one is enough to alert on, and the first one of a
// process is the one that creates its series: increase() sees no change in a series that starts at 1.
func TestAuditEntryLostAlert(t *testing.T) {
	t.Parallel()
	t.Run("OBS-107 one lost audit entry alerts at once and opens the page about lost entries", func(t *testing.T) {
		t.Parallel()
		const metric = "strait_audit_events_dropped_total"
		found := 0
		for _, group := range loadPrometheusRuleDoc(t).Groups {
			for _, rule := range group.Rules {
				if rule.Alert == "" || !strings.Contains(rule.Expr, metric) {
					continue
				}
				found++
				expr := strings.Join(strings.Fields(rule.Expr), " ")
				assert.Equal(t, "StraitAuditEventsLost", rule.Alert)
				assert.Contains(t, expr, "increase("+metric+"[15m]) > 0")
				assert.Contains(t, expr, "or ("+metric+" > 0 unless "+metric+" offset 15m)")
				assert.Equal(t, "0m", rule.For)
				assert.Equal(t, docsSite+"operations/crash-data-loss", rule.Annotations["runbook_url"])
			}
		}
		require.Equal(t, 1, found)
	})
}
