package depguardcheck

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lintScript runs a copy of the module's lint script, with the real
// configuration, over a fixture module, and returns its output and whether it
// passed. It is skipped without golangci-lint; the lint workflow has it.
func lintScript(t *testing.T, files map[string]string) (string, bool) {
	t.Helper()
	if _, err := exec.LookPath("golangci-lint"); err != nil {
		t.Skip("golangci-lint is not installed")
	}
	root := writeTree(t, files)
	for _, name := range []string{ConfigFile, "scripts/lint-go.sh"} {
		data, err := os.ReadFile(filepath.Join(moduleRoot(), filepath.FromSlash(name)))
		require.NoError(t, err)
		full := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, data, 0o600))
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "scripts/lint-go.sh")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=", "STRAIT_LINT_PARALLEL=0", "STRAIT_LINT_CONTEXT=all",
		"GOLANGCI_LINT_CACHE="+filepath.Join(t.TempDir(), "cache"))
	out, err := cmd.CombinedOutput()
	return string(out), err == nil
}

// The integration tests build only with their tag, and no lint pass set it, so
// a bare nolint passed in all of them.
func TestTheLintScriptRejectsANolintWithoutAReason(t *testing.T) {
	t.Parallel()

	tree := func(file, directive string) map[string]string {
		name := packageName(filepath.ToSlash(filepath.Dir(file)))
		files := map[string]string{
			// The script names these directories, so the fixture has them.
			"internal/crash/doc.go":    "//go:build crash\n\npackage crash\n",
			"internal/crash/plain.go":  "package crash\n",
			"internal/loadtest/doc.go": "package loadtest\n",
			"test/loadtest/doc.go":     "package loadtest\n",
			"cmd/strait/main.go":       "package main\n\nfunc main() {}\n",
		}
		files[file] = "//go:build integration\n\npackage " + name + "\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\n" +
			"func TestRemove(t *testing.T) {\n\tt.Parallel()\n\tos.Remove(t.Name()) " + directive + "\n}\n"
		return files
	}
	const reason = "//nolint:errcheck // the file may not exist."

	for _, tc := range []struct{ name, file string }{
		{"TOOL-193 in an integration test of a module", "internal/store/a_test.go"},
		{"TOOL-193 in an integration test of cmd/strait", "cmd/strait/a_test.go"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			out, passed := lintScript(t, tree(tc.file, "//nolint:errcheck"))
			assert.False(t, passed, out)
			assert.Contains(t, out, tc.file+":")
			assert.Contains(t, out, "should provide explanation")

			out, passed = lintScript(t, tree(tc.file, reason))
			assert.True(t, passed, out)
		})
	}
}
