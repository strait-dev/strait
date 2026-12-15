package telemetry

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

func TestPackagesMonitoringMetricsAreRegistered(t *testing.T) {
	t.Parallel()

	monitoringDir := filepath.Join(repoRoot(t), "packages", "monitoring")
	registered := registeredMetricNames(t)
	metricRE := regexp.MustCompile(`strait_[a-z0-9_]+`)

	ruleFiles, err := filepath.Glob(filepath.Join(monitoringDir, "alerts-*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, ruleFiles)
	for _, path := range ruleFiles {
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		var doc prometheusRuleDoc
		require.NoError(t, yaml.Unmarshal(raw, &doc))
		for _, group := range doc.Groups {
			for _, rule := range group.Rules {
				for _, token := range metricRE.FindAllString(rule.Expr, -1) {
					assert.True(t, registeredUnderSuffix(token, registered), "%s references unknown metric %s", filepath.Base(path), token)
				}
				require.NoError(t, validatePromQLShape(rule.Expr), "%s %s", path, rule.Alert)
			}
		}
	}

	dashboardPath := filepath.Join(monitoringDir, "grafana-authz-rbac-dashboard.json")
	raw, err := os.ReadFile(dashboardPath)
	require.NoError(t, err)
	var dashboard struct {
		Panels []struct {
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	require.NoError(t, json.Unmarshal(raw, &dashboard))
	var expressions int
	for _, panel := range dashboard.Panels {
		for _, target := range panel.Targets {
			if strings.TrimSpace(target.Expr) == "" {
				continue
			}
			expressions++
			for _, token := range metricRE.FindAllString(target.Expr, -1) {
				assert.True(t, registeredUnderSuffix(token, registered), "dashboard references unknown metric %s", token)
			}
			require.NoError(t, validatePromQLShape(target.Expr), target.Expr)
		}
	}
	assert.Positive(t, expressions)
}
