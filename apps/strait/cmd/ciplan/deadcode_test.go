package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func allowedDeadCode(t *testing.T) []string {
	t.Helper()
	var names []string
	for line := range strings.Lines(repoFile(t, "apps/strait/deadcode.allow")) {
		line, _, _ = strings.Cut(line, "#")
		if line = strings.TrimSpace(line); line != "" {
			names = append(names, line)
		}
	}
	return names
}

// declared lists the functions and methods the package directory declares, in
// files of any build tag, as deadcode names them.
func declared(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", dir, "*.go"))
	require.NoError(t, err)
	var names []string
	for _, path := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil {
				receiver := fn.Recv.List[0].Type
				if star, ok := receiver.(*ast.StarExpr); ok {
					receiver = star.X
				}
				if ident, ok := receiver.(*ast.Ident); ok {
					name = ident.Name + "." + name
				}
			}
			names = append(names, name)
		}
	}
	return names
}

func TestDeadCode(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-153 every name of the allowlist is a function that exists, listed once", func(t *testing.T) {
		t.Parallel()
		names := allowedDeadCode(t)
		require.NotEmpty(t, names)
		entry := regexp.MustCompile(`^strait/((?:[\w-]+/)*[\w-]+)\.((?:\w+\.)?\w+)$`)
		for _, name := range names {
			m := entry.FindStringSubmatch(name)
			if assert.NotNil(t, m, "%s: write it as importpath.Func or importpath.Type.Method", name) {
				assert.Contains(t, declared(t, m[1]), m[2], "%s is gone: remove its line", name)
			}
		}
		sorted := slices.Clone(names)
		slices.Sort(sorted)
		assert.Len(t, slices.Compact(sorted), len(names), "a name is listed twice")
	})

	t.Run("TOOL-153 build and vet runs it, with the version the cache holds", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, jobBlocks(t, repoFile(t, ".github/workflows/lint.yml"))["build"], "run: ./scripts/deadcode.sh\n")
		version := regexp.MustCompile(`golang\.org/x/tools/cmd/deadcode@v[\d.]+`)
		script := version.FindString(repoFile(t, "apps/strait/scripts/deadcode.sh"))
		require.NotEmpty(t, script)
		assert.Equal(t, script, version.FindString(cacheArms(t)["default"]))
	})

	// The script reads the real allowlist, so the stub answers with it, changed.
	allowed := allowedDeadCode(t)
	check := func(t *testing.T, dead []string) (string, error) {
		t.Helper()
		dir := t.TempDir()
		found := filepath.Join(dir, "found")
		require.NoError(t, os.WriteFile(found, []byte(strings.Join(dead, "\n")+"\n\n"), 0o600))
		stub(t, dir, "go", `cat "`+found+`"`)
		return runScript(t, dir, []string{"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH")},
			"apps/strait/scripts/deadcode.sh")
	}

	t.Run("TOOL-153 the listed functions pass", func(t *testing.T) {
		t.Parallel()
		out, err := check(t, allowed)
		require.NoError(t, err, out)
	})
	t.Run("TOOL-153 a dead function that is not listed fails", func(t *testing.T) {
		t.Parallel()
		out, err := check(t, append(slices.Clone(allowed), "strait/internal/queue.Forgotten"))
		require.Error(t, err)
		assert.Contains(t, out, "strait/internal/queue.Forgotten")
	})
	t.Run("TOOL-153 a listed function that is alive again fails", func(t *testing.T) {
		t.Parallel()
		out, err := check(t, allowed[1:])
		require.Error(t, err)
		assert.Contains(t, out, "Remove these from deadcode.allow:\n"+allowed[0])
	})
}
