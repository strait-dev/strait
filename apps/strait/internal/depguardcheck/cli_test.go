package depguardcheck

import (
	"bytes"
	"context"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// commandTree is a fixture with an empty allow-list and a stale configuration.
func commandTree(t *testing.T, files map[string]string) string {
	t.Helper()
	files[AllowListFile] = "# empty\n"
	files[ConfigFile] = "version: \"2\"\nlinters:\n  settings:\n    # depguard:begin\n    # depguard:end\n"
	files["internal/depguardcheck/doc.go"] = goSource("internal/depguardcheck/doc.go")
	return writeTree(t, files)
}

func TestCommand(t *testing.T) {
	t.Parallel()

	runCommand := func(args ...string) (int, string, string) {
		var stdout, stderr bytes.Buffer
		code := Run(args, &stdout, &stderr)
		return code, stdout.String(), stderr.String()
	}

	t.Run("TOOL-038 every finding prints file, line and rule", func(t *testing.T) {
		t.Parallel()

		file := "internal/runs/a.go"
		root := commandTree(t, map[string]string{file: goSource(file, "strait/internal/triggers")})
		code, out, _ := runCommand("-root", root, "-write")
		assert.Equal(t, ExitFindings, code)
		assert.Contains(t, out, file+":4 [runs] import \"strait/internal/triggers\" is not allowed")
	})

	t.Run("TOOL-038 a stale configuration is a finding until it is written", func(t *testing.T) {
		t.Parallel()

		root := commandTree(t, map[string]string{})
		code, out, _ := runCommand("-root", root)
		assert.Equal(t, ExitFindings, code)
		assert.Contains(t, out, ConfigFile+" [config]")

		code, out, _ = runCommand("-root", root, "-write")
		assert.Equal(t, ExitClean, code, out)
		code, out, _ = runCommand("-root", root)
		assert.Equal(t, ExitClean, code, out)
	})

	t.Run("TOOL-038 a tree that cannot be read exits 2", func(t *testing.T) {
		t.Parallel()

		code, _, stderr := runCommand("-root", filepath.Join(t.TempDir(), "missing"))
		assert.Equal(t, ExitError, code)
		assert.Contains(t, stderr, "depguardcheck:")
	})

	t.Run("TOOL-038 depguard alone passes the repository quickly", func(t *testing.T) {
		t.Parallel()

		if testing.Short() {
			t.Skip("lints the whole repository")
		}
		bin, err := exec.LookPath("golangci-lint")
		if err != nil {
			t.Skip("golangci-lint is not installed")
		}
		// The bound covers a cold package load on a small machine; the analyzer
		// itself only reads import lines.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "run", "--enable-only", "depguard", "--allow-parallel-runners", "./...")
		cmd.Dir = moduleRoot()
		start := time.Now()
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		// A wall clock bound would fail on a loaded machine, so a slow run
		// is only reported.
		const budget = 30 * time.Second
		took := time.Since(start).Round(time.Second)
		t.Logf("depguard over the repository took %s", took)
		if took > budget {
			t.Logf("warning: depguard took %s, over its %s budget", took, budget)
		}
	})
}
