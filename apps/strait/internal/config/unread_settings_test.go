package config

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every setting is read by something outside this package. One that nothing reads
// is accepted and documented, and changes nothing.
func TestCFG123_EverySettingIsRead(t *testing.T) {
	t.Parallel()

	unread := map[string]string{
		"OTLP_METRIC_ENDPOINT":     "the docs say it is reserved",
		"OTLP_METRIC_ENABLED":      "the docs say it is reserved",
		"WEBHOOK_DISPATCH_TIMEOUT": "the webhook package has a fixed timeout and does not take this one",
	}

	var code strings.Builder
	for _, root := range []string{filepath.Join("..", "..", "cmd"), ".."} {
		require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			source, err := os.ReadFile(path)
			code.Write(source)
			return err
		}))
	}
	read := map[string]bool{}
	for _, match := range regexp.MustCompile(`\.([A-Z]\w+)`).FindAllStringSubmatch(code.String(), -1) {
		read[match[1]] = true
	}

	for _, field := range configFields() {
		name := field.Tag.Get("env")
		if unread[name] != "" {
			assert.False(t, read[field.Name], "%s is read now: take it off the list", name)
			continue
		}
		assert.True(t, read[field.Name], "%s (Config.%s) is accepted and nothing reads it", name, field.Name)
	}
}
