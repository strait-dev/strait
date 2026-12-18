package telemetry

import (
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var updateMetricReference = flag.Bool("update-metric-reference", false, "rewrite the table of apps/docs/operations/metrics.mdx")

// undescribedMetrics says what the metrics count whose declaration has no description. An
// entry goes away with the description of its declaration.
var undescribedMetrics = map[string]string{
	"strait_api_enqueue_admissions_total":            "Requests for room in the queue of a project, by outcome",
	"strait_api_ignored_read_failures_total":         "Reads refused because a statement failed and the handler still reported success",
	"strait_cache_cas_rejects_total":                 "Cache writes refused because a newer value was there",
	"strait_cache_fail_open_total":                   "Cache operations that failed and were passed over, by namespace and operation",
	"strait_cache_operations_total":                  "Cache lookups and writes, by namespace and result",
	"strait_cachebus_events_total":                   "Cache invalidation messages, by action, namespace and direction",
	"strait_cachebus_lag_seconds":                    "Time from the send of a cache invalidation message to its receipt",
	"strait_permission_cache_entries":                "Entries in the permission cache",
	"strait_permission_cache_evictions_total":        "Entries removed from the permission cache",
	"strait_permission_cache_hits_total":             "Permission lookups that the cache answered",
	"strait_permission_cache_misses_total":           "Permission lookups that the cache did not answer",
	"strait_project_state_cache_hits_total":          "Project state lookups that the cache answered",
	"strait_project_state_cache_invalidations_total": "Invalidations of the project state cache",
	"strait_project_state_cache_misses_total":        "Project state lookups that the cache did not answer",
	"strait_quota_cache_entries":                     "Entries in the project limit cache",
	"strait_quota_cache_evictions_total":             "Entries removed from the project limit cache",
	"strait_quota_cache_hits_total":                  "Project limit lookups that the cache answered",
	"strait_quota_cache_misses_total":                "Project limit lookups that the cache did not answer",
	"strait_redis_breaker_transitions_total":         "State changes of the Redis circuit breaker",
	"strait_seal_key_version_unavailable_total":      "Sealed values that could not be opened because their key version is gone",
}

// metricTableHeader starts the generated part of the page. It ends with the page.
const metricTableHeader = "| Metric | Type | Meaning |\n| --- | --- | --- |\n"

// checkMetricReference compares the table of the docs with what the code declares, so
// no metric is added, renamed or removed without the page that lists them.
func checkMetricReference(t *testing.T, declared []declaredInstrument) {
	t.Helper()
	path := filepath.Join(repoRoot(t), "apps", "docs", "operations", "metrics.mdx")
	page, err := os.ReadFile(path)
	require.NoError(t, err)
	intro, table, found := strings.Cut(string(page), metricTableHeader)
	require.True(t, found, "%s has no metric table", path)

	want := metricTable(t, declared)
	if *updateMetricReference {
		require.NoError(t, os.WriteFile(path, []byte(intro+metricTableHeader+want), 0o644))
		return
	}
	const update = "run: go test ./internal/telemetry -run TestExportedMetricNames -update-metric-reference"
	wantRows, gotRows := strings.Split(want, "\n"), strings.Split(table, "\n")
	for _, row := range wantRows {
		assert.True(t, slices.Contains(gotRows, row), "the page does not have this row, %s\n%s", update, row)
	}
	for _, row := range gotRows {
		assert.True(t, slices.Contains(wantRows, row), "no metric has this row, %s\n%s", update, row)
	}
}

func metricTable(t *testing.T, declared []declaredInstrument) string {
	t.Helper()
	// Two places may declare one metric; the first with a description describes it.
	metrics := map[string]declaredInstrument{}
	for _, instrument := range declared {
		name := instrument.exportedName()
		if known, ok := metrics[name]; !ok || known.description == "" {
			metrics[name] = instrument
		}
	}
	cell := strings.NewReplacer("|", "\\|", "{", "\\{", "<", "\\<", "\n", " ")
	var table strings.Builder
	for _, name := range slices.Sorted(maps.Keys(metrics)) {
		description := metrics[name].description
		fallback, listed := undescribedMetrics[name]
		assert.False(t, listed && description != "", "%s has a description now: remove it from undescribedMetrics", name)
		if description == "" {
			description = fallback
		}
		assert.NotEmpty(t, description, "%s declares %s without a description", metrics[name].position, name)
		fmt.Fprintf(&table, "| `%s` | %s | %s |\n", name, metricKind(metrics[name].constructor), cell.Replace(description))
	}
	return table.String()
}

// metricKind is the type a scrape shows: a counter that can go down is a gauge there.
func metricKind(constructor string) string {
	switch {
	case strings.Contains(constructor, "UpDownCounter"), strings.Contains(constructor, "Gauge"):
		return "gauge"
	case strings.Contains(constructor, "Histogram"):
		return "histogram"
	default:
		return "counter"
	}
}
