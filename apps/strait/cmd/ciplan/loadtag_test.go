package main

import (
	"go/ast"
	"go/build/constraint"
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

// loadTests lists the tests of internal/loadtest by whether they drive a running
// server, which each of those reaches through setupHarness.
func loadTests(t *testing.T) (live, offline []string) {
	t.Helper()
	files, err := filepath.Glob("../../internal/loadtest/*_test.go")
	require.NoError(t, err)
	for _, path := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !isTest(fn) {
				continue
			}
			server := false
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if name, ok := n.(*ast.Ident); ok && name.Name == "setupHarness" {
					server = true
				}
				return !server
			})
			if server {
				live = append(live, fn.Name.Name)
			} else {
				offline = append(offline, fn.Name.Name)
			}
		}
	}
	return live, offline
}

// No test suite builds with the loadtest tag alone, so without a step of its own
// the load framework's tests run nowhere.
func TestTheLoadFrameworkTestsRunInCI(t *testing.T) {
	t.Parallel()
	static := jobBlocks(t, repoFile(t, ".github/workflows/static.yml"))["static"]
	command := regexp.MustCompile(`go test [^"\n]*-tags=loadtest -skip '\^\(([\w|]+)\)\\\$' \./internal/loadtest/\.\.\."`).
		FindStringSubmatch(static)
	require.NotNil(t, command, "the static job runs the load framework tests")
	skipped := strings.Split(command[1], "|")
	live, offline := loadTests(t)

	t.Run("TOOL-167 the step skips only the tests that need a server", func(t *testing.T) {
		t.Parallel()
		require.NotEmpty(t, live)
		assert.ElementsMatch(t, live, skipped)
		assert.Greater(t, len(offline), 50, "most of the framework tests need no server")
	})

	t.Run("TOOL-167 a change to the framework runs this check", func(t *testing.T) {
		t.Parallel()
		affected := moduleGraph(t).affected([]string{"apps/strait/internal/loadtest/chaos_verdict_test.go"})
		assert.Contains(t, affected, ciplanPkg)
	})
}

// The Vegeta suite reaches its database through testutil, which builds only with
// the integration tag, so each of its files asks for both tags: vet and lint with
// loadtest alone then skip the suite instead of failing to build it.
func TestTheVegetaSuiteBuildsOnlyWithBothTags(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("../../test/loadtest/*_test.go")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	t.Run("TOOL-190 every Vegeta suite file needs the loadtest and integration tags", func(t *testing.T) {
		t.Parallel()
		with := func(tags ...string) func(string) bool {
			return func(tag string) bool { return slices.Contains(tags, tag) }
		}
		for _, path := range files {
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			line, _, _ := strings.Cut(string(data), "\n")
			expr, err := constraint.Parse(line)
			require.NoError(t, err, path)
			assert.True(t, expr.Eval(with("loadtest", "integration")), path)
			assert.False(t, expr.Eval(with("loadtest")), path)
			assert.False(t, expr.Eval(with("integration")), path)
		}
	})
}
