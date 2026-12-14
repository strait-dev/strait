package gostmtlint

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checkTree(t *testing.T, files map[string]string) []Problem {
	t.Helper()
	root := t.TempDir()
	for _, dir := range scannedDirs {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o755))
	}
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
	}
	problems, err := Check(root)
	require.NoError(t, err)
	return problems
}

func TestTOOL192_GoStatements(t *testing.T) {
	t.Parallel()

	const function = "package a\n\nfunc f() {\n\tgo func() {}()\n}\n"
	found := map[string]struct {
		file, body string
		line       int
	}{
		"TOOL-192 a go statement with a function literal": {
			file: "internal/a/a.go", body: function, line: 4,
		},
		"TOOL-192 a go statement with a method": {
			file: "internal/a/a.go", body: "package a\n\ntype s struct{}\n\nfunc (s) run() {}\n\nfunc f() { go s{}.run() }\n", line: 7,
		},
		"TOOL-192 a go statement inside another function literal": {
			file: "cmd/strait/a.go", body: "package main\n\nvar f = func() {\n\tfunc() {\n\t\tgo g()\n\t}()\n}\n\nfunc g() {}\n", line: 5,
		},
		"TOOL-192 a go statement in a file no build reads by default": {
			file: "internal/a/a.go", body: "//go:build crash && windows\n\n" + function, line: 6,
		},
		"TOOL-192 the Go method of a sync.WaitGroup variable": {
			file: "internal/a/a.go", body: "package a\n\nimport \"sync\"\n\nfunc f() {\n\tvar wg sync.WaitGroup\n\twg.Go(f)\n}\n", line: 7,
		},
		"TOOL-192 the Go method of a sync.WaitGroup field": {
			file: "internal/a/a.go", body: "package a\n\nimport \"sync\"\n\ntype s struct{ wg *sync.WaitGroup }\n\nfunc (x s) f() { x.wg.Go(x.f) }\n", line: 7,
		},
	}
	for name, tc := range found {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, []Problem{{File: tc.file, Line: tc.line}}, checkTree(t, map[string]string{tc.file: tc.body}))
		})
	}

	t.Run("TOOL-192 tests, test tools, comments and strings are not findings", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, checkTree(t, map[string]string{
			"internal/a/a_test.go":        function,
			"internal/a/testdata/a.go":    function,
			"internal/crash/a.go":         function,
			"internal/loadtest/a/a.go":    function,
			"internal/testutil/a.go":      function,
			"test/loadtest/a.go":          function,
			"internal/a/a.go":             "package a\n\n// go func() {}()\nconst s = `go func() {}()`\n",
			"internal/crashpoint/note.md": "go func() {}()",
		}))
	})

	t.Run("TOOL-192 a package whose name starts like an exempt one is read", func(t *testing.T) {
		t.Parallel()
		assert.Len(t, checkTree(t, map[string]string{"internal/crashpoint/a.go": function}), 1)
	})

	t.Run("TOOL-192 a finding names its file and line and what to use", func(t *testing.T) {
		t.Parallel()
		message := Problem{File: "internal/a/a.go", Line: 4}.String()
		assert.Contains(t, message, "internal/a/a.go:4 ")
		assert.Contains(t, message, "tick.Scope")
	})

	t.Run("TOOL-192 a file that does not parse is an error", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(root, "cmd"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "internal"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, "internal", "a.go"), []byte("package"), 0o600))
		_, err := Check(root)
		require.ErrorContains(t, err, "internal/a.go")
	})
}

func TestRetiredImports(t *testing.T) {
	t.Parallel()

	imports := func(path string) string { return "package a\n\nimport _ \"" + path + "\"\n" }
	root := t.TempDir()
	for rel, content := range map[string]string{
		"internal/a/a.go":          imports("github.com/sourcegraph/conc"),
		"internal/a/a_test.go":     imports("github.com/sourcegraph/conc/pool"),
		"internal/crash/a.go":      imports("github.com/alitto/pond/v2"),
		"test/load/a.go":           imports("github.com/failsafe-go/failsafe-go/retrypolicy"),
		"internal/a/testdata/a.go": imports("github.com/sourcegraph/conc"),
		"internal/b/b.go":          imports("github.com/leonardomso/tick"),
		"internal/c/c.go":          imports("github.com/sourcegraph/concrete"),
	} {
		full := filepath.Join(root, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
	}
	problems, err := CheckImports(root)
	require.NoError(t, err)
	files := make([]string, len(problems))
	for i, p := range problems {
		files[i] = p.File
	}
	assert.Equal(t, []string{"internal/a/a.go", "internal/a/a_test.go", "internal/crash/a.go", "test/load/a.go"}, files)
	assert.Contains(t, problems[0].String(), "github.com/leonardomso/tick")
}

func TestRepositoryHasNoRetiredImport(t *testing.T) {
	t.Parallel()

	problems, err := CheckImports(filepath.Join("..", ".."))
	require.NoError(t, err)
	assert.Empty(t, problems)
}

func TestServerCodeHasNoGoStatement(t *testing.T) {
	t.Parallel()

	// TOOL-192: there is no allow-list. Give the goroutine an owner instead.
	problems, err := Check(filepath.Join("..", ".."))
	require.NoError(t, err)
	assert.Empty(t, problems)
}
