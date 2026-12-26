package events

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The outbox is the only change feed: no tracked file brings back the previous
// change data capture service or its package.
func TestNoChangeDataCaptureReferenceRemains(t *testing.T) {
	t.Parallel()
	root := filepath.Join("..", "..", "..", "..")
	list := exec.CommandContext(t.Context(), "git", "ls-files", "-z")
	list.Dir = root
	out, err := list.Output()
	require.NoError(t, err)

	// Files that name the removed things in order to refuse them or to test the
	// warning for them, and release notes.
	allowed := map[string]bool{
		"apps/strait/internal/config/removed_env.go":                                        true,
		"apps/strait/internal/config/removed_env_test.go":                                   true,
		"apps/strait/internal/migrationlint/final_schema_retired_names_integration_test.go": true,
		"apps/strait/internal/events/removed_test.go":                                       true,
	}
	banned := regexp.MustCompile(`(?i)sequin|internal/cdc`)

	checked := 0
	for name := range strings.SplitSeq(string(out), "\x00") {
		// The frozen previous schema keeps its own history. The system benchmark
		// runs the previous release next to this one and fakes the service that
		// release still needs at startup.
		if name == "" || allowed[name] || strings.HasSuffix(name, "CHANGELOG.md") ||
			strings.HasPrefix(name, "apps/strait/migrations/v1/") ||
			strings.HasPrefix(name, "apps/strait/test/loadtest/sysbench/") ||
			name == "apps/docs/development/system-benchmark.mdx" {
			continue
		}
		assert.False(t, banned.MatchString(name), "file %s", name)
		path := filepath.Join(root, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		checked++
		// The regular expression reads the whole repository in minutes under the race detector, so it only
		// finds the place in a file that has one of the words.
		lower := bytes.ToLower(content)
		if !bytes.Contains(lower, []byte("sequin")) && !bytes.Contains(lower, []byte("internal/cdc")) {
			continue
		}
		if match := banned.Find(content); match != nil {
			line := bytes.Count(content[:bytes.Index(content, match)], []byte("\n")) + 1 //nolint:gocritic // match was found in content
			assert.Failf(t, "reference to the removed change feed", "%s:%d: %s", name, line, match)
		}
	}
	assert.Positive(t, checked)
}
