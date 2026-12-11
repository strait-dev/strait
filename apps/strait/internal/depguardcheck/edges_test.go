package depguardcheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// documentedTable reads the allowed edges table of the architecture overview.
// A row may name several modules, and "any module" stands for every module.
func documentedTable(t *testing.T) map[string][]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(moduleRoot(), filepath.FromSlash(overviewDoc)))
	require.NoError(t, err)

	_, section, ok := strings.Cut(string(data), "\n### Allowed edges\n")
	require.True(t, ok, "the overview has no \"Allowed edges\" section")
	names := regexp.MustCompile("`([a-z]+)`")
	// A cell that names nothing yields nil, which is what Table holds.
	backticked := func(cell string) []string {
		var out []string //nolint:prealloc // an empty cell must stay nil
		for _, m := range names.FindAllStringSubmatch(cell, -1) {
			out = append(out, m[1])
		}
		return out
	}

	rows := map[string][]string{}
	inTable := false
	for line := range strings.SplitSeq(section, "\n") {
		if !strings.HasPrefix(line, "|") {
			if inTable {
				break
			}
			continue
		}
		inTable = true
		cells := strings.Split(strings.Trim(line, "|"), "|")
		require.Len(t, cells, 2, line)
		imports := backticked(cells[1])
		if strings.Contains(cells[1], "any module") {
			imports = []string{allModules}
		}
		for _, module := range backticked(cells[0]) {
			slices.Sort(imports)
			rows[module] = imports
		}
	}
	return rows
}

// allowedFixture has one file per module that imports exactly what the table
// allows it, plus the shared packages.
func allowedFixture() map[string]string {
	files := map[string]string{}
	for _, row := range Table() {
		var imports []string
		for _, to := range row.MayImport {
			if to != allModules {
				imports = append(imports, internalImport("internal/"+to))
				continue
			}
			for _, other := range Table() {
				// rest and mcp importing each other would be a cycle.
				if other.Module != "rest" && other.Module != "mcp" {
					imports = append(imports, internalImport("internal/"+other.Module))
				}
			}
		}
		imports = append(imports, internalImport("internal/domain"))
		file := "internal/" + row.Module + "/a.go"
		files[file] = goSource(file, imports...)
	}
	loader := "internal/rules/loader/a.go"
	files[loader] = goSource(loader, internalImport("internal/rules"), internalImport("internal/principals"), internalImport("internal/store"))
	return files
}

func TestAllowedEdges(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-025 the rules carry the table of the architecture overview", func(t *testing.T) {
		t.Parallel()

		documented := documentedTable(t)
		fromRules := map[string][]string{}
		for _, row := range Table() {
			imports := slices.Clone(row.MayImport)
			slices.Sort(imports)
			fromRules[row.Module] = imports
		}
		assert.Equal(t, fromRules, documented)
	})

	t.Run("TOOL-025 the golangci configuration is the generated one", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, CheckConfig(realConfig(t), Units(), realAllowList(t)))
	})

	t.Run("TOOL-025 every allowed edge passes the Go check", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, checkTree(t, allowedFixture()))
	})

	t.Run("TOOL-025 golangci-lint passes a module set with exactly the allowed imports", func(t *testing.T) {
		t.Parallel()

		out, clean := lint(t, writeTree(t, allowedFixture()), "depguard")
		assert.True(t, clean, out)
	})
}

var forbiddenEdges = []struct {
	from, to string
	allowed  string
}{
	{from: "runs", to: "triggers", allowed: "cache, dispatch, events, projects, ratelimit, record, usage"},
	{from: "rules", to: "dispatch", allowed: "no other internal package"},
	{from: "record", to: "runs", allowed: "projects"},
}

func TestForbiddenEdges(t *testing.T) {
	t.Parallel()

	files := map[string]string{}
	for _, e := range forbiddenEdges {
		file := "internal/" + e.from + "/a.go"
		files[file] = goSource(file, internalImport("internal/"+e.to))
	}

	t.Run("TOOL-026 the Go check names the file, the rule and the allowed list", func(t *testing.T) {
		t.Parallel()

		findings := checkTree(t, files)
		for _, e := range forbiddenEdges {
			requireFinding(t, findings, "internal/"+e.from+"/a.go", e.from, e.allowed)
		}
		assert.Len(t, findings, len(forbiddenEdges))
	})

	t.Run("TOOL-026 golangci-lint reports the importing file, the rule and the allowed list", func(t *testing.T) {
		t.Parallel()

		out, clean := lint(t, writeTree(t, files), "depguard")
		require.False(t, clean, out)
		for _, e := range forbiddenEdges {
			requireLintFinding(t, out, "internal/"+e.from+"/a.go", e.from, "strait/internal/"+e.to, e.allowed)
		}
	})
}

func TestRulesStaysPure(t *testing.T) {
	t.Parallel()

	file := "internal/rules/a.go"
	impure := map[string]string{
		file: goSource(file, internalImport("internal/store"), "net/http", "database/sql", "os", "github.com/jackc/pgx/v5"),
	}

	t.Run("TOOL-033 the store, the network and the driver are flagged in rules", func(t *testing.T) {
		t.Parallel()

		findings := checkTree(t, impure)
		for _, imp := range []string{"strait/internal/store", "net/http", "database/sql", `"os"`, "github.com/jackc/pgx/v5"} {
			requireFinding(t, findings, file, "rules", imp)
		}
	})

	t.Run("TOOL-033 golangci-lint flags the same imports", func(t *testing.T) {
		t.Parallel()

		out, clean := lint(t, writeTree(t, impure), "depguard")
		require.False(t, clean, out)
		for _, imp := range []string{"strait/internal/store", "net/http", "database/sql", "'os'", "github.com/jackc/pgx/v5"} {
			requireLintFinding(t, out, file, "rules", imp)
		}
	})

	t.Run("TOOL-033 pure helpers and the table loader stay allowed", func(t *testing.T) {
		t.Parallel()

		loader := "internal/rules/loader/a.go"
		assert.Empty(t, checkTree(t, map[string]string{
			file:   goSource(file, internalImport("internal/domain"), "net/url", "time", "strings"),
			loader: goSource(loader, internalImport("internal/store"), internalImport("internal/principals")),
		}))
	})

	t.Run("TOOL-033 reading the clock in rules fails the lint", func(t *testing.T) {
		t.Parallel()

		out, clean := lint(t, writeTree(t, map[string]string{
			"internal/rules/clock.go": "package rules\n\nimport \"time\"\n\nfunc Now() time.Time { return time.Now() }\n",
			"internal/runs/clock.go":  "package runs\n\nimport \"time\"\n\nfunc Now() time.Time { return time.Now() }\n",
		}), "forbidigo")
		require.False(t, clean, out)
		assert.Contains(t, out, "internal/rules/clock.go:")
		assert.NotContains(t, out, "internal/runs/clock.go:", "only rules may not read the clock")
	})
}

// holdsGoFiles reports whether dir or a directory below it has Go source. A
// removed package can leave empty directories in a working copy.
func holdsGoFiles(t *testing.T, dir string) bool {
	t.Helper()
	found := false
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".go") {
			found = true
			return fs.SkipAll
		}
		return nil
	}))
	return found
}

func TestUnlistedPackage(t *testing.T) {
	t.Parallel()

	file := "internal/foo/a.go"
	files := map[string]string{file: goSource(file, internalImport("internal/domain"))}

	t.Run("TOOL-037 a package with no rule fails and says to add it", func(t *testing.T) {
		t.Parallel()

		requireFinding(t, checkTree(t, files), file, unlistedRule, "add it to the allowed edges")
	})

	t.Run("TOOL-037 golangci-lint fails on the same package", func(t *testing.T) {
		t.Parallel()

		out, clean := lint(t, writeTree(t, files), "depguard")
		require.False(t, clean, out)
		requireLintFinding(t, out, file, unlistedRule, "add it to the allowed edges")
	})

	t.Run("TOOL-037 every package of the repository has a rule", func(t *testing.T) {
		t.Parallel()

		entries, err := os.ReadDir(filepath.Join(moduleRoot(), "internal"))
		require.NoError(t, err)
		for _, e := range entries {
			if !e.IsDir() || !holdsGoFiles(t, filepath.Join(moduleRoot(), "internal", e.Name())) {
				continue
			}
			file := "internal/" + e.Name() + "/x.go"
			_, ruled := unitFor(Units(), file)
			assert.True(t, ruled || Exempt(file), "internal/%s has no import rule", e.Name())
		}
	})
}
