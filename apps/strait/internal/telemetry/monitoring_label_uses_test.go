package telemetry

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

type labelUse struct {
	source string
	metric string
	label  string
}

var (
	selectorRE    = regexp.MustCompile(`\b(strait_[a-z0-9_]+)\{([^}]*)\}`)
	matcherRE     = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=~|!~|!=|=)\s*"`)
	aggregationRE = regexp.MustCompile(`\b(?:sum|max|min|avg|count)\b`)
	byClauseRE    = regexp.MustCompile(`^\s*by\s*\(([^)]*)\)\s*`)
	legendLabelRE = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_]+)\s*\}\}`)
	alertLabelRE  = regexp.MustCompile(`\$labels\.([a-zA-Z0-9_]+)`)
)

// familyOf returns the family a queried series belongs to: a histogram is
// queried through its _bucket, _count and _sum series.
func familyOf(emitted map[string]map[string]bool, series string) string {
	if _, ok := emitted[series]; ok {
		return series
	}
	for _, suffix := range []string{"_bucket", "_count", "_sum"} {
		if base, ok := strings.CutSuffix(series, suffix); ok {
			return base
		}
	}
	return series
}

func hasLabel(emitted map[string]map[string]bool, series, label string) bool {
	if label == "le" && strings.HasSuffix(series, "_bucket") {
		return true
	}
	// instance is added by the scrape. job is too, and a query that means a
	// strait job by it would silently read the scrape job, so it is not
	// allowed here.
	return label == "instance" || emitted[familyOf(emitted, series)][label]
}

// exprLabelUses returns the labels an expression filters or groups each metric
// by.
func exprLabelUses(source, expr string) []labelUse {
	var uses []labelUse
	for _, selector := range selectorRE.FindAllStringSubmatch(expr, -1) {
		for _, matcher := range matcherRE.FindAllStringSubmatch(selector[2], -1) {
			uses = append(uses, labelUse{source: source, metric: selector[1], label: matcher[1]})
		}
	}
	for _, group := range aggregations(expr) {
		for _, name := range queriedMetricRE.FindAllString(group.body, -1) {
			for _, label := range group.by {
				uses = append(uses, labelUse{source: source, metric: name, label: label})
			}
		}
	}
	return uses
}

type aggregation struct {
	body string
	by   []string
}

// aggregations returns each grouped aggregation of expr, written either as
// sum by (a) (body) or as sum(body) by (a).
func aggregations(expr string) []aggregation {
	var found []aggregation
	for _, match := range aggregationRE.FindAllStringIndex(expr, -1) {
		rest := expr[match[1]:]
		var by string
		if clause := byClauseRE.FindStringSubmatch(rest); clause != nil {
			by, rest = clause[1], rest[len(clause[0]):]
		}
		body, after, ok := parenthesized(rest)
		if !ok {
			continue
		}
		if clause := byClauseRE.FindStringSubmatch(after); by == "" && clause != nil {
			by = clause[1]
		}
		if by == "" {
			continue
		}
		group := aggregation{body: body}
		for label := range strings.SplitSeq(by, ",") {
			group.by = append(group.by, strings.TrimSpace(label))
		}
		found = append(found, group)
	}
	return found
}

func parenthesized(s string) (body, after string, ok bool) {
	s = strings.TrimLeft(s, " \t\n")
	if !strings.HasPrefix(s, "(") {
		return "", "", false
	}
	depth := 0
	for i, r := range s {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return s[1:i], s[i+1:], true
			}
		}
	}
	return "", "", false
}

// outputLabelUses returns the uses of the labels a panel legend or an alert
// annotation reads from the result of expr.
func outputLabelUses(source, expr string, labels []string) []labelUse {
	var uses []labelUse
	groups := aggregations(expr)
	for _, label := range labels {
		if len(groups) > 0 {
			// The result carries only the grouped labels, which exprLabelUses
			// already checks against the metric.
			grouped := false
			for _, group := range groups {
				grouped = grouped || strings.Contains(","+strings.Join(group.by, ",")+",", ","+label+",")
			}
			if grouped {
				continue
			}
			uses = append(uses, labelUse{source: source + " (not in by clause)", metric: expr, label: label})
			continue
		}
		for _, name := range queriedMetricRE.FindAllString(expr, -1) {
			uses = append(uses, labelUse{source: source, metric: name, label: label})
		}
	}
	return uses
}

func submatches(re *regexp.Regexp, s string) []string {
	matches := re.FindAllStringSubmatch(s, -1)
	found := make([]string, 0, len(matches))
	for _, match := range matches {
		found = append(found, match[1])
	}
	return found
}

// monitoringLabelUses returns every label the rule files and the dashboards
// filter, group or print by.
func monitoringLabelUses(t *testing.T) []labelUse {
	t.Helper()
	monitoring := filepath.Join(moduleRoot(t), "monitoring")
	var uses []labelUse

	for _, query := range monitoringQueries(t) {
		uses = append(uses, exprLabelUses(query.source, query.expr)...)
	}

	for _, path := range []string{
		filepath.Join(monitoring, "prometheus-rules.yaml"),
		filepath.Join(monitoring, "grafana", "audit-alerts.yaml"),
	} {
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		var doc struct {
			Groups []struct {
				Rules []struct {
					Alert       string            `yaml:"alert"`
					Expr        string            `yaml:"expr"`
					Annotations map[string]string `yaml:"annotations"`
				} `yaml:"rules"`
			} `yaml:"groups"`
		}
		require.NoError(t, yaml.Unmarshal(raw, &doc))
		for _, group := range doc.Groups {
			for _, rule := range group.Rules {
				var labels []string
				for _, text := range rule.Annotations {
					labels = append(labels, submatches(alertLabelRE, text)...)
				}
				uses = append(uses, outputLabelUses(filepath.Base(path)+" "+rule.Alert, rule.Expr, labels)...)
			}
		}
	}

	dashboards, err := filepath.Glob(filepath.Join(monitoring, "grafana", "*.json"))
	require.NoError(t, err)
	for _, path := range dashboards {
		for _, panel := range loadGrafanaDashboard(t, path).Dashboard.Panels {
			for _, target := range panel.Targets {
				source := filepath.Base(path) + " [" + panel.Title + "]"
				uses = append(uses, outputLabelUses(source, target.Expr, submatches(legendLabelRE, target.LegendFormat))...)
			}
		}
	}
	return uses
}

func TestMonitoringLabelUseParser(t *testing.T) {
	t.Parallel()

	t.Run("OBS-057 reads matchers and both grouping forms", func(t *testing.T) {
		t.Parallel()
		expr := `histogram_quantile(0.9, sum by (le, a) (rate(strait_x_bucket{b="1",c!~"2"}[5m]))) / max(strait_y) by (d)`
		uses := exprLabelUses("s", expr)
		got := make([]string, 0, len(uses))
		for _, use := range uses {
			got = append(got, use.metric+" "+use.label)
		}
		assert.ElementsMatch(t, []string{
			"strait_x_bucket b", "strait_x_bucket c", "strait_x_bucket le", "strait_x_bucket a", "strait_y d",
		}, got)
	})
}
