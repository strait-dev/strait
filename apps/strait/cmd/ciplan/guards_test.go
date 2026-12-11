package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scanningTests finds the tests of the default build that read files of other
// packages. A test does when it, or a function or value of its package's test
// files that it names, holds a path that leaves the package directory for one
// that holds module files, or finds its directory at run time.
func scanningTests(t *testing.T, module string) map[string][]string {
	t.Helper()
	packages, err := goList(t.Context(), module, "")
	require.NoError(t, err)
	moduleAbs, err := filepath.Abs(module)
	require.NoError(t, err)

	found := make(map[string][]string)
	for i := range packages {
		p := &packages[i]
		if len(p.testFiles()) == 0 {
			continue
		}
		dir := filepath.Join(moduleAbs, filepath.FromSlash(p.Dir))
		// Top-level names of the test files, each with the names it uses and
		// whether it holds such a path itself.
		uses := make(map[string][]string)
		marked := make(map[string]bool)
		var tests []string
		for _, name := range p.testFiles() {
			file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.SkipObjectResolution)
			require.NoError(t, err)
			for _, decl := range file.Decls {
				for _, top := range topLevelNames(decl) {
					if leavesPackage(top.node, dir, moduleAbs) {
						marked[top.name] = true
					}
					uses[top.name] = append(uses[top.name], usedNames(top.node)...)
					if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && isTestName(fn.Name.Name) {
						tests = append(tests, fn.Name.Name)
					}
				}
			}
		}
		for grew := true; grew; {
			grew = false
			for name, used := range uses {
				if !marked[name] && slices.ContainsFunc(used, func(u string) bool { return marked[u] }) {
					marked[name], grew = true, true
				}
			}
		}
		for _, test := range tests {
			if marked[test] {
				found[p.Dir] = append(found[p.Dir], test)
			}
		}
		slices.Sort(found[p.Dir])
	}
	return found
}

type topLevel struct {
	name string
	node ast.Node
}

// topLevelNames is the top-level names a declaration gives, each with the syntax
// that defines it. A method goes by its own name, as the selectors that call it
// do.
func topLevelNames(decl ast.Decl) []topLevel {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		return []topLevel{{d.Name.Name, d}}
	case *ast.GenDecl:
		var names []topLevel
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.ValueSpec:
				for _, n := range s.Names {
					names = append(names, topLevel{n.Name, s})
				}
			case *ast.TypeSpec:
				names = append(names, topLevel{s.Name.Name, s})
			}
		}
		return names
	}
	return nil
}

func isTestName(name string) bool {
	return strings.HasPrefix(name, "Test") || strings.HasPrefix(name, "Fuzz")
}

// leavesPackage reports whether node holds a path that, from the package
// directory, names a directory or file outside it that is the module, inside it
// or holds it; or a call that finds the working directory or the source file at
// run time, which tests do to walk up to the module. A path is a string that
// starts with ../, or a bare .. handed to a function of the path, file path or
// os packages: a bare .. elsewhere is test input.
func leavesPackage(node ast.Node, dir, module string) bool {
	leaves := false
	path := func(expr ast.Expr, bare bool) {
		lit, ok := expr.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return
		}
		value, err := strconv.Unquote(lit.Value)
		if err != nil || !strings.HasPrefix(value, "../") && (!bare || value != "..") {
			return
		}
		target := filepath.Join(dir, filepath.FromSlash(value))
		if _, err := os.Stat(target); err != nil || within(target, dir) {
			return
		}
		if within(target, module) || within(module, target) {
			leaves = true
		}
	}
	ast.Inspect(node, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.BasicLit:
			path(n, false)
		case *ast.CallExpr:
			if pkg, _ := selector(n.Fun); oneOf(pkg, "filepath", "path", "os") {
				for _, arg := range n.Args {
					path(arg, true)
				}
			}
		case *ast.SelectorExpr:
			if pkg, name := selector(n); pkg == "runtime" && name == "Caller" || pkg == "os" && name == "Getwd" {
				leaves = true
			}
		}
		return !leaves
	})
	return leaves
}

// selector splits pkg.Name, and is empty for any other expression.
func selector(expr ast.Expr) (pkg, name string) {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	x, ok := sel.X.(*ast.Ident)
	if !ok {
		return "", ""
	}
	return x.Name, sel.Sel.Name
}

func within(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, "../")
}

// usedNames is every identifier node uses, selectors' names included.
func usedNames(node ast.Node) []string {
	var names []string
	ast.Inspect(node, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			names = append(names, id.Name)
		}
		return true
	})
	return names
}

func TestEveryTestThatReadsAnotherPackageIsGuarded(t *testing.T) {
	t.Parallel()
	found := scanningTests(t, "../..")
	listed := make(map[string][]string)
	whole := make(map[string]bool)
	for _, g := range slices.Concat(sourceGuards, repositoryGuards) {
		listed[g.dir] = append(listed[g.dir], g.tests...)
		if len(g.tests) == 0 {
			whole[g.dir] = true
		}
	}

	t.Run("TOOL-181 every test that reads another package's files is in a guard", func(t *testing.T) {
		t.Parallel()
		require.NotEmpty(t, found)
		for dir, tests := range found {
			if whole[dir] || slices.Contains(staticPackages, dir) {
				continue
			}
			for _, test := range tests {
				assert.Contains(t, listed[dir], test,
					"%s in %s reads files of another package: add it to sourceGuards in guards.go", test, dir)
			}
		}
	})
	t.Run("TOOL-181 every guard names a test that reads another package's files", func(t *testing.T) {
		t.Parallel()
		for dir, tests := range listed {
			require.NotEmpty(t, found[dir], dir)
			for _, test := range tests {
				assert.Contains(t, found[dir], test, "%s in %s is gone or reads no other package", test, dir)
			}
		}
		for _, dir := range staticPackages {
			assert.NotEmpty(t, found[dir], dir)
		}
	})
	t.Run("TOOL-181 the packages tested whole need no guard", func(t *testing.T) {
		t.Parallel()
		static := jobBlocks(t, repoFile(t, ".github/workflows/static.yml"))["static"]
		assert.Contains(t, static, `"lint-rules=cd apps/strait && go test -count=1 -timeout=10m ./internal/depguardcheck/ ./internal/httputil/"`)
		assert.Contains(t, static, `"readmes=cd apps/strait && go test -count=1 ./internal/docscheck/..."`)
		// Both run on every change to a Go input.
		s := choose(pullRequest(t, "feature", false), []string{"apps/strait/internal/queue/claim.go"}, true, true)
		assert.True(t, s.Checks["go"])
		assert.True(t, s.Checks["docs"])
	})
}

func TestTheFinderSeesEveryWayOutOfAPackage(t *testing.T) {
	t.Parallel()
	module := t.TempDir()
	write := func(name, content string) {
		path := filepath.Join(module, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
	write("go.mod", "module example\n\ngo 1.26\n")
	write("a/a.go", "package a\n")
	write("b/b.go", "package b\n")
	write("b/helpers_test.go", `package b

import (
	"path/filepath"
	"runtime"
)

const sibling = "../a"

func root() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Dir(file)
}

func up() string { return filepath.Join("..", "..") }
`)
	write("b/b_test.go", `package b

import (
	"os"
	"strings"
	"testing"
)

func TestByConstant(t *testing.T) { _, _ = os.ReadDir(sibling) }
func TestByHelper(t *testing.T)   { _ = root() }
func TestByJoin(t *testing.T)     { _ = up() }
func TestByLiteral(t *testing.T)  { _, _ = os.ReadFile("../a/a.go") }
func TestInputOnly(t *testing.T) {
	_ = strings.Contains("x", "..")
	_ = strings.TrimSpace("../../etc/passwd")
}
func FuzzInputOnly(f *testing.F) { f.Add("..") }
`)

	t.Run("TOOL-181 a path through a constant, a helper or a join is found, test input is not", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, map[string][]string{
			"b": {"TestByConstant", "TestByHelper", "TestByJoin", "TestByLiteral"},
		}, scanningTests(t, module))
	})
}

func TestTheStaticJobRunsTheGuards(t *testing.T) {
	t.Parallel()
	static := jobBlocks(t, repoFile(t, ".github/workflows/static.yml"))["static"]
	pr := pullRequest(t, "feature", false)

	t.Run("TOOL-182 the guards run on every change to a Go input, push included", func(t *testing.T) {
		t.Parallel()
		_, goChecks, found := strings.Cut(static, "if want go; then")
		require.True(t, found)
		goChecks, _, _ = strings.Cut(goChecks, "\n          fi\n")
		assert.Contains(t, goChecks, `"guards=cd apps/strait && go run ./cmd/ciplan guards"`)
		assert.True(t, choose(pr, []string{"apps/strait/internal/api/runs.go"}, true, true).Checks["go"])
		assert.True(t, choose(event(t, "push", `{}`), nil, false, false).Checks["go"])
	})
	t.Run("TOOL-182 the repository scan runs on every run, whatever changed", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, static,
			"if want repository; then\n            checks+=(\"repository=cd apps/strait && go run ./cmd/ciplan guards -repository\")")
		for _, changed := range [][]string{
			{"apps/docs/concepts/jobs.mdx"},
			{".github/workflows/lint.yml"},
			{"apps/app/src/main.tsx"},
			{"README.md"},
			{"apps/strait/internal/api/runs.go"},
		} {
			assert.True(t, choose(pr, changed, true, false).Checks["repository"], changed)
		}
		assert.True(t, choose(event(t, "push", `{}`), nil, false, false).Checks["repository"])
	})
	t.Run("TOOL-182 a platform scope opened in internal/api runs the store test that lists them", func(t *testing.T) {
		t.Parallel()
		s := choose(pr, []string{"apps/strait/internal/api/runs.go"}, true, true)
		require.True(t, s.Checks["go"])
		var runs []string
		for _, run := range goTests(sourceGuards) {
			if slices.Contains(run, "./internal/store") {
				runs = run
			}
		}
		require.NotEmpty(t, runs)
		pattern := runs[slices.Index(runs, "-run")+1]
		assert.Regexp(t, pattern, "TestPlatformAccessIsListed")
		assert.Regexp(t, pattern, "TestRUNS146_EveryRunWriterHasACostDecision")
		assert.NotRegexp(t, pattern, "TestPlatformAccessIsListedToo")
	})
	t.Run("TOOL-182 whole packages and named tests run apart", func(t *testing.T) {
		t.Parallel()
		runs := goTests([]guard{{dir: "cmd/x"}, {dir: "internal/y", tests: []string{"TestB", "TestA"}}})
		assert.Equal(t, [][]string{
			{"test", "-count=1", "-timeout=10m", "./cmd/x"},
			{"test", "-count=1", "-timeout=10m", "-run", "^(TestA|TestB)$", "./internal/y"},
		}, runs)
	})
}
