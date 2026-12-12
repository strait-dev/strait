package telemetry

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every worker replica reports the same queue totals, one series per status. A
// query therefore takes the max over replicas, and keeps the statuses apart or
// picks one.
func TestQueueDepthQueries(t *testing.T) {
	t.Parallel()
	queueDepthRE := regexp.MustCompile(`\bstrait_queue_depth\b`)

	t.Run("OBS-055 reads one series per status, never summed over replicas", func(t *testing.T) {
		t.Parallel()
		var checked int
		for _, query := range monitoringQueries(t) {
			if !queueDepthRE.MatchString(query.expr) {
				continue
			}
			checked++
			assert.True(t,
				strings.Contains(query.expr, `max by (status) (strait_queue_depth)`) ||
					strings.Contains(query.expr, `max(strait_queue_depth{status="queued"})`),
				"%s: %s", query.source, query.expr)
		}
		require.GreaterOrEqual(t, checked, 4)
	})

	t.Run("OBS-055 alerts on queued runs only", func(t *testing.T) {
		t.Parallel()
		exprs := map[string]string{}
		for _, group := range loadPrometheusRuleDoc(t).Groups {
			for _, rule := range group.Rules {
				exprs[rule.Alert+rule.Record] = rule.Expr
			}
		}
		assert.Equal(t, `max(strait_queue_depth{status="queued"}) > 10000`, exprs["StraitQueueDepthHigh"])
		assert.Equal(t, `sum(max by (status) (strait_queue_depth))`, exprs["strait:queue_depth"])
	})
}
