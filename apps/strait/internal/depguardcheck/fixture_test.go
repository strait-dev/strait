package depguardcheck

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// moduleRoot is apps/strait, as seen from this package's directory.
func moduleRoot() string { return filepath.Join("..", "..") }

func realConfig(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(moduleRoot(), ConfigFile))
	require.NoError(t, err)
	return string(data)
}

func realAllowList(t *testing.T) []Edge {
	t.Helper()
	edges, err := LoadAllowList(filepath.Join(moduleRoot(), filepath.FromSlash(AllowListFile)))
	require.NoError(t, err)
	return edges
}

// source renders a Go file that imports each path for its side effects.
func goSource(file string, imports ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "package %s\n", packageName(path.Dir(file)))
	if len(imports) == 0 {
		return b.String()
	}
	b.WriteString("\nimport (\n")
	for _, imp := range imports {
		fmt.Fprintf(&b, "\t_ %q\n", imp)
	}
	b.WriteString(")\n")
	return b.String()
}

func packageName(dir string) string {
	if strings.HasPrefix(dir, "cmd/") {
		return "main"
	}
	return path.Base(dir)
}

// internalImport is the import path of a directory of the module.
func internalImport(dir string) string { return modulePath + "/" + dir }

// writeTree writes a module named like the real one: the given files, an empty
// package for every internal import they name, and a stand-in for the database
// driver so the tree resolves without the network.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()

	write := func(rel, content string) {
		full := filepath.Join(root, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
	}

	write("go.mod", "module "+modulePath+"\n\ngo 1.26\n\nrequire github.com/jackc/pgx/v5 v5.0.0\n\nreplace github.com/jackc/pgx/v5 => ./_stubs/pgx\n")
	write("_stubs/pgx/go.mod", "module github.com/jackc/pgx/v5\n\ngo 1.26\n")
	write("_stubs/pgx/pgx.go", "package pgx\n")
	for _, sub := range []string{"pgconn", "pgtype", "pgxpool"} {
		write("_stubs/pgx/"+sub+"/"+sub+".go", "package "+sub+"\n")
	}

	dirs := map[string]bool{}
	for file := range files {
		dirs[path.Dir(file)] = true
	}
	for file, content := range files {
		write(file, content)
		for _, line := range strings.Split(content, "\n") {
			_, quoted, ok := strings.Cut(line, `_ "`+modulePath+"/")
			if !ok {
				continue
			}
			dir := strings.TrimSuffix(quoted, `"`)
			if !dirs[dir] {
				dirs[dir] = true
				write(dir+"/doc.go", "package "+packageName(dir)+"\n")
			}
		}
	}
	return root
}

// lint runs golangci-lint with the repository's configuration on a fixture tree
// and returns its output and whether it reported nothing. The test is skipped
// when golangci-lint is not installed; the lint workflow has it.
func lint(t *testing.T, root string, linters string) (string, bool) {
	t.Helper()
	bin, err := exec.LookPath("golangci-lint")
	if err != nil {
		t.Skip("golangci-lint is not installed")
	}
	config, err := filepath.Abs(filepath.Join(moduleRoot(), ConfigFile))
	require.NoError(t, err)
	data, err := os.ReadFile(config)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, ConfigFile), data, 0o600))

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "run",
		"--config", ConfigFile,
		"--enable-only", linters,
		"--allow-parallel-runners",
		"--max-issues-per-linter=0",
		"--max-same-issues=0",
		"--output.text.print-issued-lines=false",
		"./...")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=", "GOLANGCI_LINT_CACHE="+filepath.Join(t.TempDir(), "cache"))
	out, err := cmd.CombinedOutput()
	return string(out), err == nil
}

// requireLintFinding asserts that one output line names the file and the rule
// and contains every fragment.
func requireLintFinding(t *testing.T, output, file, rule string, fragments ...string) {
	t.Helper()
	for _, line := range strings.Split(output, "\n") {
		if !strings.Contains(line, file+":") || !strings.Contains(line, "list '"+rule+"'") {
			continue
		}
		all := true
		for _, f := range fragments {
			all = all && strings.Contains(line, f)
		}
		if all {
			return
		}
	}
	require.Failf(t, "missing finding", "no line for %s from rule %s containing %q in:\n%s", file, rule, fragments, output)
}

// checkTree runs the Go check on a fixture tree.
func checkTree(t *testing.T, files map[string]string, edges ...Edge) []Finding {
	t.Helper()
	findings, err := Check(writeTree(t, files), Units(), edges)
	require.NoError(t, err)
	return findings
}

func requireFinding(t *testing.T, findings []Finding, file, rule, fragment string) {
	t.Helper()
	for _, f := range findings {
		if f.File == file && f.Rule == rule && strings.Contains(f.Message, fragment) {
			return
		}
	}
	require.Failf(t, "missing finding", "no %s finding in %s containing %q, got %v", rule, file, fragment, findings)
}
