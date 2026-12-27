package telemetry

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

// docsSite serves the pages of apps/docs at their paths, without the extension.
const docsSite = "https://docs.strait.dev/"

var (
	recordedNameRE = regexp.MustCompile(`strait:[a-z0-9_]+`)
	quotedRE       = regexp.MustCompile(`"[^"]*"`)
	alertNameRE    = regexp.MustCompile("`((?:Strait|Audit)[A-Z][A-Za-z0-9]+)`")
)

// alertRule is what the checks below read of an alert of either rule file.
type alertRule struct {
	expr, after, runbook string
}

// TestAlertRules checks what an operator meets when an alert fires: an expression
// that can fire, and the runbook that says what to do.
func TestAlertRules(t *testing.T) {
	t.Parallel()
	alerts, records := loadAlertRules(t)
	pages := docsPages(t)

	t.Run("OBS-101 every alert reads a metric the code registers", func(t *testing.T) {
		t.Parallel()
		registered := registeredMetricNames(t)
		for name, alert := range alerts {
			assert.Empty(t, unknownMetrics(alert.expr, records, registered), name)
		}
		for name, expr := range records {
			assert.Empty(t, unknownMetrics(expr, records, registered), name)
		}
	})

	t.Run("OBS-102 every runbook link opens a page that names the alert", func(t *testing.T) {
		t.Parallel()
		linked := 0
		for name, alert := range alerts {
			if alert.runbook == "" {
				continue
			}
			linked++
			assert.Empty(t, runbookProblem(name, alert.runbook, pages), name)
		}
		assert.Positive(t, linked)
	})

	// An audit entry that was dropped is lost for good, so one is enough. The first one of a process creates
	// its series, and increase() sees no change in a series that starts at 1.
	t.Run("OBS-107 one lost audit entry alerts at once and opens the page about lost entries", func(t *testing.T) {
		t.Parallel()
		const metric = "strait_audit_events_dropped_total"
		alert, ok := alerts["StraitAuditEventsLost"]
		require.True(t, ok)
		expr := strings.Join(strings.Fields(alert.expr), " ")
		assert.Contains(t, expr, "increase("+metric+"[15m]) > 0")
		assert.Contains(t, expr, "or ("+metric+" > 0 unless "+metric+" offset 15m)")
		assert.Equal(t, "0m", alert.after)
		assert.Equal(t, docsSite+"operations/crash-data-loss", alert.runbook)
	})

	// Copies the SIEM rejects are dropped and the breaker stays closed, so no other alert sees them.
	t.Run("OBS-107 one batch the SIEM rejects alerts at once", func(t *testing.T) {
		t.Parallel()
		const metric = `strait_audit_siem_failed_total{reason="siem_4xx"}`
		alert, ok := alerts["AuditSIEMEventsRejected"]
		require.True(t, ok)
		expr := strings.Join(strings.Fields(alert.expr), " ")
		assert.Contains(t, expr, "increase("+metric+"[15m]) > 0")
		assert.Contains(t, expr, "or ("+metric+" > 0 unless "+metric+" offset 15m)")
		assert.Equal(t, "0m", alert.after)
		assert.Equal(t, docsSite+"operations/audit-alerts", alert.runbook)
	})

	// A failed background task is a bug, and its loop can be gone until a restart, so one is enough.
	t.Run("OBS-109 one failed background task alerts at once and opens its page", func(t *testing.T) {
		t.Parallel()
		const metric = "strait_background_task_failures_total"
		alert, ok := alerts["StraitBackgroundTaskFailed"]
		require.True(t, ok)
		expr := strings.Join(strings.Fields(alert.expr), " ")
		assert.Contains(t, expr, "increase("+metric+"[15m]) > 0")
		assert.Contains(t, expr, "or ("+metric+" > 0 unless "+metric+" offset 15m)")
		assert.Equal(t, "0m", alert.after)
		const page = "operations/background-task-failures"
		assert.Equal(t, docsSite+page, alert.runbook)
		for _, kind := range []string{taskPanicked, taskLost, taskStuck} {
			assert.Contains(t, pages[page], "| `"+kind+"` |")
		}
	})

	t.Run("OBS-102 every alert an operations page names exists and links to a runbook", func(t *testing.T) {
		t.Parallel()
		for page, body := range pages {
			if !strings.HasPrefix(page, "operations/") {
				continue
			}
			for _, match := range alertNameRE.FindAllStringSubmatch(body, -1) {
				alert, ok := alerts[match[1]]
				if assert.True(t, ok, "%s names %s, which no rule file has", page, match[1]) {
					assert.NotEmpty(t, alert.runbook, "%s names %s, which links to no runbook", page, match[1])
				}
			}
		}
	})
}

// The checks must be able to fail.
func TestAlertRuleChecksFindProblems(t *testing.T) {
	t.Parallel()
	registered := map[string]struct{}{"strait_queue_depth": {}, "strait_runs": {}, "strait_wait_seconds": {}}
	records := map[string]string{"strait:queue_depth": "max(strait_queue_depth)"}

	for expr, want := range map[string][]string{
		"max(strait_queue_depth) > 1":                nil,
		"strait:queue_depth > 1":                     nil,
		"rate(strait_runs_total[5m]) > 1":            nil,
		"rate(strait_wait_seconds_bucket[5m]) > 1":   nil,
		"max(strait_gone) > strait:queue_depth":      {"strait_gone"},
		"strait:gone > 1":                            {"strait:gone"},
		"vector(1) > 0":                              {"no strait metric"},
		`up{job="strait_queue_depth_of_nobody"} < 1`: {"no strait metric"},
	} {
		t.Run("OBS-101 "+expr, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, want, unknownMetrics(expr, records, registered))
		})
	}

	pages := map[string]string{"operations/queue": "Use this when `StraitOld` fires."}
	for url, wantProblem := range map[string]bool{
		docsSite + "operations/queue":               false,
		docsSite + "operations/gone":                true,
		"https://wiki.example.com/operations/queue": true,
	} {
		t.Run("OBS-102 "+url, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, wantProblem, runbookProblem("StraitOld", url, pages) != "")
		})
	}
	t.Run("OBS-102 a page that does not name the alert", func(t *testing.T) {
		t.Parallel()
		assert.NotEmpty(t, runbookProblem("StraitNew", docsSite+"operations/queue", pages))
	})
}

// unknownMetrics returns the names an expression reads that neither the code
// registers nor a recording rule defines.
func unknownMetrics(expr string, records map[string]string, registered map[string]struct{}) []string {
	expr = quotedRE.ReplaceAllString(expr, `""`)
	recorded := recordedNameRE.FindAllString(expr, -1)
	names := queriedMetricRE.FindAllString(recordedNameRE.ReplaceAllString(expr, ""), -1)
	if len(recorded)+len(names) == 0 {
		return []string{"no strait metric"}
	}
	var unknown []string
	for _, name := range recorded {
		if _, ok := records[name]; !ok {
			unknown = append(unknown, name)
		}
	}
	for _, name := range names {
		if !registeredUnderSuffix(name, registered) {
			unknown = append(unknown, name)
		}
	}
	return unknown
}

// registeredUnderSuffix finds the instrument of a scraped name: the exporter adds
// the histogram suffixes, and _total to a counter declared without it.
func registeredUnderSuffix(name string, registered map[string]struct{}) bool {
	return slices.ContainsFunc([]string{"", "_total", "_bucket", "_count", "_sum"}, func(suffix string) bool {
		base, ok := strings.CutSuffix(name, suffix)
		if !ok {
			return false
		}
		_, ok = registered[base]
		return ok
	})
}

// runbookProblem says what is wrong with the runbook link of an alert, empty when
// nothing is.
func runbookProblem(alert, url string, pages map[string]string) string {
	page, ok := strings.CutPrefix(url, docsSite)
	if !ok {
		return url + " is not a page of " + docsSite
	}
	body, ok := pages[page]
	if !ok {
		return "apps/docs has no page " + page
	}
	if !strings.Contains(body, "`"+alert+"`") {
		return page + " does not name the alert"
	}
	return ""
}

// loadAlertRules reads the alerts and the recording rules of both rule files.
func loadAlertRules(t *testing.T) (alerts map[string]alertRule, records map[string]string) {
	t.Helper()
	alerts, records = make(map[string]alertRule), make(map[string]string)
	for _, file := range []string{locateRulesFile(t), filepath.Join(moduleRoot(t), "monitoring", "grafana", "audit-alerts.yaml")} {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		var doc prometheusRuleDoc
		require.NoError(t, yaml.Unmarshal(raw, &doc))
		for _, group := range doc.Groups {
			for _, rule := range group.Rules {
				if rule.Alert != "" {
					alerts[rule.Alert] = alertRule{expr: rule.Expr, after: rule.For, runbook: rule.Annotations["runbook_url"]}
				} else {
					records[rule.Record] = rule.Expr
				}
			}
		}
	}
	require.NotEmpty(t, alerts)
	return alerts, records
}

// docsPages returns the pages a runbook link may open, by their path on the site.
func docsPages(t *testing.T) map[string]string {
	t.Helper()
	root := filepath.Join(repoRoot(t), "apps", "docs")
	pages := make(map[string]string)
	for _, folder := range []string{"operations", "guides"} {
		files, err := filepath.Glob(filepath.Join(root, folder, "*.mdx"))
		require.NoError(t, err)
		require.NotEmpty(t, files, folder)
		for _, file := range files {
			raw, err := os.ReadFile(file)
			require.NoError(t, err)
			pages[folder+"/"+strings.TrimSuffix(filepath.Base(file), ".mdx")] = string(raw)
		}
	}
	return pages
}
