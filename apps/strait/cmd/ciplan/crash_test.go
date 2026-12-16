package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const crashPackage = "../../internal/crash"

// crashTests lists the top-level tests of internal/crash from the files a Linux
// crash build holds. It reads the source, so the check compiles nothing.
func crashTests(t *testing.T) []string {
	t.Helper()
	linux := build.Default
	linux.GOOS, linux.GOARCH, linux.BuildTags = "linux", "amd64", []string{"crash"}
	files, err := filepath.Glob(filepath.Join(crashPackage, "*_test.go"))
	require.NoError(t, err)
	var tests []string
	for _, path := range files {
		built, err := linux.MatchFile(crashPackage, filepath.Base(path))
		require.NoError(t, err)
		if !built {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && isTest(fn) {
				tests = append(tests, fn.Name.Name)
			}
		}
	}
	slices.Sort(tests)
	return tests
}

// isTest reports whether go test runs fn as a test.
func isTest(fn *ast.FuncDecl) bool {
	name, found := strings.CutPrefix(fn.Name.Name, "Test")
	if !found || fn.Recv != nil || len(fn.Type.Params.List) != 1 {
		return false
	}
	if first, _ := utf8.DecodeRuneInString(name); unicode.IsLower(first) {
		return false
	}
	star, ok := fn.Type.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "T"
}

type shardFilter struct {
	Name    string `json:"name"`
	Run     string `json:"run"`
	Skip    string `json:"skip"`
	Nightly bool   `json:"nightly"`
}

// splitProblems is what crash-shards.sh check reports for a shard list.
func splitProblems(tests []string, shards []shardFilter) []string {
	var problems []string
	claims := make(map[string]int)
	for _, shard := range shards {
		run := regexp.MustCompile(shard.Run)
		var skip *regexp.Regexp
		if shard.Skip != "" {
			skip = regexp.MustCompile(shard.Skip)
		}
		selected := 0
		for _, name := range tests {
			if !run.MatchString(name) || (skip != nil && skip.MatchString(name)) {
				continue
			}
			selected++
			if !shard.Nightly {
				claims[name]++
			}
		}
		if selected == 0 {
			problems = append(problems, fmt.Sprintf("shard %s selects no test", shard.Name))
		}
	}
	for _, name := range tests {
		if claims[name] != 1 {
			problems = append(problems, fmt.Sprintf("%s is in %d shards: add it to exactly one in .github/crash-shards.json", name, claims[name]))
		}
	}
	return problems
}

func TestEveryCrashTestIsInOneShard(t *testing.T) {
	t.Parallel()
	tests := crashTests(t)

	t.Run("TOOL-140 every crash test of the source is in exactly one regular shard", func(t *testing.T) {
		t.Parallel()
		var shards []shardFilter
		require.NoError(t, json.Unmarshal([]byte(repoFile(t, ".github/crash-shards.json")), &shards))
		require.NotEmpty(t, shards)
		require.Contains(t, tests, "TestRunCostKilledAfterCall")
		assert.NotContains(t, tests, "TestMain")
		assert.Empty(t, splitProblems(tests, shards))
	})

	t.Run("TOOL-140 a test in no shard or two, and an empty shard, are reported", func(t *testing.T) {
		t.Parallel()
		problems := splitProblems([]string{"TestA", "TestB", "TestC"}, []shardFilter{
			{Name: "one", Run: "^TestA$"},
			{Name: "two", Run: "^Test(A|C)$", Skip: "^TestC$"},
			{Name: "none", Run: "^TestGone$"},
			{Name: "night", Run: "^TestB$", Nightly: true},
		})
		assert.Equal(t, []string{
			"shard none selects no test",
			"TestA is in 2 shards: add it to exactly one in .github/crash-shards.json",
			"TestB is in 0 shards: add it to exactly one in .github/crash-shards.json",
			"TestC is in 0 shards: add it to exactly one in .github/crash-shards.json",
		}, problems)
	})

	t.Run("TOOL-140 the static checks run this test", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, repoFile(t, ".github/workflows/static.yml"),
			`"crash-shards=cd apps/strait && go test -count=1 -run 'TestEveryCrashTestIsInOneShard|TestCrashTestsLiveWhereCIRunsThem' ./cmd/ciplan/"`)
	})

	t.Run("TOOL-140 the crash job check lists the tests once", func(t *testing.T) {
		t.Parallel()
		if _, err := exec.LookPath("jq"); err != nil {
			t.Skip("the shard check needs jq, which a CI runner has")
		}
		dir := t.TempDir()
		calls := filepath.Join(dir, "calls")
		stub(t, dir, "go", `echo "$*" >>"`+calls+`"
printf 'TestA\nTestB\nTestC\nok\tstrait/internal/crash\t0.1s\n'`)
		check := func(shards string) (string, error) {
			file := filepath.Join(t.TempDir(), "shards.json")
			require.NoError(t, os.WriteFile(file, []byte(shards), 0o600))
			return runScript(t, dir, []string{"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH")},
				"apps/strait/scripts/crash-shards.sh", "check", file)
		}
		out, err := check(`[{"name":"a","run":"^Test(A|B)$"},{"name":"c","run":"^Test","skip":"^Test(A|B)$"}]`)
		require.NoError(t, err, out)
		data, err := os.ReadFile(calls)
		require.NoError(t, err)
		assert.Equal(t, "test -tags crash -list . ./internal/crash/\n", string(data))

		out, err = check(`[{"name":"a","run":"^Test(A|B)$"},{"name":"b","run":"^TestB$"}]`)
		require.Error(t, err)
		assert.Contains(t, out, "TestB is in 2 shards")
		assert.Contains(t, out, "TestC is in no shard")
	})
}

// crashOnlyTestDirs lists the directories under root that hold a test file which
// only a build with the crash tag compiles.
func crashOnlyTestDirs(t *testing.T, root string) []string {
	t.Helper()
	with := build.Default
	with.GOOS, with.GOARCH, with.BuildTags = "linux", "amd64", strings.Split(allTags, ",")
	without := with
	without.BuildTags = slices.DeleteFunc(slices.Clone(with.BuildTags), func(tag string) bool { return tag == "crash" })

	dirs := make(map[string]bool)
	require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		dir, name := filepath.Split(path)
		tagged, err := with.MatchFile(dir, name)
		if err != nil {
			return err
		}
		plain, err := without.MatchFile(dir, name)
		if err != nil {
			return err
		}
		if tagged && !plain {
			rel, err := filepath.Rel(root, dir)
			if err != nil {
				return err
			}
			dirs[filepath.ToSlash(rel)] = true
		}
		return nil
	}))
	return slices.Sorted(maps.Keys(dirs))
}

// Only the crash workflow builds with the tag, and it tests four directories. A
// crash test anywhere else would never run.
func TestCrashTestsLiveWhereCIRunsThem(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-170 every test that needs the crash tag is in a package the crash workflow tests", func(t *testing.T) {
		t.Parallel()
		crash := repoFile(t, ".github/workflows/crash.yml")
		assert.Contains(t, crash, "go test -tags crash -count=1 ./internal/crashpoint/... ./internal/approvals/... ./internal/workflows/...")
		assert.Contains(t, repoFile(t, ".github/scripts/crash-job.sh"), "./internal/crash/...")
		dirs := crashOnlyTestDirs(t, "../..")
		require.Contains(t, dirs, "internal/crash")
		for _, dir := range dirs {
			first, second, _ := strings.Cut(dir, "/")
			second, _, _ = strings.Cut(second, "/")
			assert.Contains(t, []string{"internal/crash", "internal/crashpoint", "internal/approvals", "internal/workflows"}, first+"/"+second,
				"%s holds a crash test no job runs", dir)
		}
	})

	t.Run("TOOL-170 a crash test in another package is found", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		for name, constraint := range map[string]string{
			"queue/kill_test.go":   "crash",
			"store/both_test.go":   "crash && integration",
			"store/either_test.go": "crash || integration",
			"api/plain_test.go":    "!longtest",
		} {
			require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte("//go:build "+constraint+"\n\npackage x\n"), 0o600))
		}
		assert.Equal(t, []string{"queue", "store"}, crashOnlyTestDirs(t, root))
	})
}
