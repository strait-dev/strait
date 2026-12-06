package docscheck

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// repoFile reads a file by its path from the repository root.
func repoFile(t *testing.T, rel string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", rel))
	require.NoError(t, err, rel)
	return data
}

// permittedLicenses is the license rule for new dependencies: MIT, BSD, ISC and Apache-2.0.
var permittedLicenses = []string{"Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "MIT"}

func TestDependencyPolicy(t *testing.T) {
	t.Parallel()

	t.Run("the license check allows only MIT, BSD, ISC and Apache-2.0", func(t *testing.T) {
		t.Parallel()
		script := string(repoFile(t, "apps/strait/scripts/check-licenses.sh"))
		match := regexp.MustCompile(`(?m)^allowed="([^"]+)"$`).FindStringSubmatch(script)
		require.NotNil(t, match, "the script must set allowed=\"...\"")

		got := strings.Split(match[1], ",")
		slices.Sort(got)
		assert.Equal(t, permittedLicenses, got)
		assert.Contains(t, script, `--allowed_licenses="$allowed"`, "the allowed list must reach go-licenses")
		assert.NotContains(t, script, "--disallowed_types", "a deny list lets an unknown license through")
	})

	t.Run("CI runs the license check script", func(t *testing.T) {
		t.Parallel()
		workflow := string(repoFile(t, ".github/workflows/security.yml"))

		assert.Contains(t, workflow, "./scripts/check-licenses.sh")
		assert.NotContains(t, workflow, "go-licenses check", "the workflow must call the script, not carry its own copy of the rule")
	})

	t.Run("Renovate pins packages before 1.0 and reviews major upgrades", func(t *testing.T) {
		t.Parallel()
		var cfg struct {
			Extends        []string `json:"extends"`
			IgnoreUnstable bool     `json:"ignoreUnstable"`
			RangeStrategy  string   `json:"rangeStrategy"`
			PackageRules   []struct {
				MatchCurrentVersion string   `json:"matchCurrentVersion"`
				MatchUpdateTypes    []string `json:"matchUpdateTypes"`
				RangeStrategy       string   `json:"rangeStrategy"`
				Automerge           *bool    `json:"automerge"`
				Labels              []string `json:"labels"`
			} `json:"packageRules"`
		}
		require.NoError(t, json.Unmarshal(repoFile(t, "renovate.json"), &cfg))

		assert.NotEmpty(t, cfg.Extends, "the config must extend a preset so every manager is enabled")
		assert.True(t, cfg.IgnoreUnstable, "only stable releases are proposed")
		assert.Equal(t, "pin", cfg.RangeStrategy)

		var pre1, major bool
		for _, rule := range cfg.PackageRules {
			if rule.MatchCurrentVersion == "<1.0.0" {
				pre1 = rule.RangeStrategy == "pin" && rule.Automerge != nil && !*rule.Automerge
			}
			if slices.Contains(rule.MatchUpdateTypes, "major") {
				major = slices.Contains(rule.Labels, "needs-load-and-crash") && rule.Automerge != nil && !*rule.Automerge
			}
		}
		assert.True(t, pre1, "a rule must pin packages below 1.0.0 and turn automerge off")
		assert.True(t, major, "a rule must label major updates needs-load-and-crash and turn automerge off")
	})

	t.Run("a workflow validates the Renovate config", func(t *testing.T) {
		t.Parallel()
		workflow := string(repoFile(t, ".github/workflows/renovate-config.yml"))

		assert.Contains(t, workflow, "renovate-config-validator --strict")
	})
}
