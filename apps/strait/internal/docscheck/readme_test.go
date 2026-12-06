package docscheck

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// undocumented lists the packages under apps/strait/internal that do not yet
// have a README.md following the module template. Remove a package from this
// list in the same pull request that writes its README; the test fails while a
// documented or deleted package stays listed, so the list only shrinks.
var undocumented = []string{
	"api",
	"apikeycache",
	"billing",
	"bundle",
	"cache",
	"cdc",
	"clickhouse",
	"config",
	"crypto",
	"dbscan",
	"debug",
	"domain",
	"e2e",
	"errors",
	"eventfilter",
	"health",
	"httputil",
	"logdrain",
	"migrationlint",
	"notification",
	"pubsub",
	"queue",
	"ratelimit",
	"scheduler",
	"store",
	"telemetry",
	"testutil",
	"transactional",
	"webhook",
	"worker",
	"workflow",
}

const templateDoc = "apps/strait/docs/contributing/module-readme.md"

// TestModuleREADMEs is the docs CI check: every package under
// apps/strait/internal has a README.md with the module template headings in
// order, unless it is on the undocumented allowlist.
func TestModuleREADMEs(t *testing.T) {
	t.Parallel()

	internalDir, err := filepath.Abs("..")
	require.NoError(t, err)
	pkgs, err := Packages(internalDir)
	require.NoError(t, err)
	require.Contains(t, pkgs, "docscheck", "package discovery must find this package")

	for _, pkg := range pkgs {
		content, readErr := os.ReadFile(filepath.Join(internalDir, pkg, "README.md"))
		allowed := slices.Contains(undocumented, pkg)

		var problems []string
		switch {
		case os.IsNotExist(readErr):
			problems = []string{"README.md is missing"}
		case readErr != nil:
			require.NoError(t, readErr, "read %s/README.md", pkg)
		default:
			problems = CheckREADME(pkg, string(content))
		}

		if allowed {
			assert.NotEmpty(t, problems,
				"internal/%s/README.md now follows the template: remove %q from the undocumented list in readme_test.go", pkg, pkg)
			continue
		}
		assert.Empty(t, problems,
			"internal/%s/README.md does not follow the module template in %s:\n  %s",
			pkg, templateDoc, strings.Join(problems, "\n  "))
	}

	for _, pkg := range undocumented {
		assert.Contains(t, pkgs, pkg,
			"undocumented list names %q, which is no longer a package under internal/: remove it", pkg)
	}
}

func TestUndocumentedListIsSortedAndUnique(t *testing.T) {
	t.Parallel()

	assert.True(t, slices.IsSorted(undocumented), "keep the undocumented list sorted")
	assert.Len(t, slices.Compact(slices.Clone(undocumented)), len(undocumented), "undocumented list has duplicates")
}

func validREADME(pkg string) string {
	var b strings.Builder
	b.WriteString("# " + pkg + "\n\nWhat it owns.\n")
	for _, heading := range TemplateHeadings {
		b.WriteString("\n## " + heading + "\n\nNone.\n")
	}
	return b.String()
}

func TestCheckREADME(t *testing.T) {
	t.Parallel()

	valid := validREADME("runs")

	tests := []struct {
		name    string
		pkg     string
		content string
		want    []string
	}{
		{
			name:    "template in order passes",
			pkg:     "runs",
			content: valid,
		},
		{
			name:    "extra headings between template headings pass",
			pkg:     "runs",
			content: strings.Replace(valid, "## Hides", "### Errors\n\n## Notes\n\n## Hides", 1),
		},
		{
			name:    "wrong package name in the title",
			pkg:     "runs",
			content: strings.Replace(valid, "# runs", "# queue", 1),
			want:    []string{`first heading must be "# runs", found "# queue"`},
		},
		{
			name:    "no title",
			pkg:     "runs",
			content: strings.Replace(valid, "# runs\n", "", 1),
			want:    []string{`first heading must be "# runs", found "## Interface"`},
		},
		{
			name:    "empty file",
			pkg:     "runs",
			content: "",
			want: append([]string{`first heading must be "# runs", found none`},
				missingAll()...),
		},
		{
			name:    "missing heading",
			pkg:     "runs",
			content: strings.Replace(valid, "## Seams\n", "", 1),
			want:    []string{`missing heading "## Seams"`},
		},
		{
			name:    "headings swapped",
			pkg:     "runs",
			content: swap(valid, "## Data", "## Edges"),
			want:    []string{`heading "## Data" is out of order`},
		},
		{
			name:    "level-three heading does not count",
			pkg:     "runs",
			content: strings.Replace(valid, "## Testing", "### Testing", 1),
			want:    []string{`missing heading "## Testing"`},
		},
		{
			name:    "headings inside a code fence do not count",
			pkg:     "runs",
			content: strings.Replace(valid, "## Testing\n", "```markdown\n## Testing\n```\n", 1),
			want:    []string{`missing heading "## Testing"`},
		},
		{
			name: "a longer fence is not closed by a shorter one",
			pkg:  "runs",
			content: strings.Replace(valid, "## Testing\n",
				"````markdown\n```\n## Testing\n````\n", 1),
			want: []string{`missing heading "## Testing"`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, CheckREADME(tt.pkg, tt.content))
		})
	}
}

func TestCheckREADMELongLines(t *testing.T) {
	t.Parallel()

	valid := validREADME("runs")

	t.Run("a long line under the limit does not hide later headings", func(t *testing.T) {
		t.Parallel()
		content := strings.Replace(valid, "What it owns.", strings.Repeat("x", maxLineBytes/2), 1)
		assert.Empty(t, CheckREADME("runs", content))
	})

	t.Run("a line over the limit fails instead of passing or hiding headings", func(t *testing.T) {
		t.Parallel()
		content := strings.Replace(valid, "What it owns.", strings.Repeat("x", maxLineBytes+1), 1)
		got := CheckREADME("runs", content)
		require.Len(t, got, 1)
		assert.Contains(t, got[0], "cannot read the README")
		assert.Contains(t, got[0], "token too long")
	})
}

func missingAll() []string {
	out := make([]string, 0, len(TemplateHeadings))
	for _, heading := range TemplateHeadings {
		out = append(out, `missing heading "## `+heading+`"`)
	}
	return out
}

// swap exchanges the first occurrences of a and b in s.
func swap(s, a, b string) string {
	const placeholder = "\x00"
	s = strings.Replace(s, a, placeholder, 1)
	s = strings.Replace(s, b, a, 1)
	return strings.Replace(s, placeholder, b, 1)
}

func TestPackages(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeFile(t, filepath.Join(root, "runs", "runs.go"), "package runs\n")
	writeFile(t, filepath.Join(root, "nested", "inner", "inner.go"), "package inner\n")
	writeFile(t, filepath.Join(root, "docsonly", "README.md"), "# docsonly\n")
	writeFile(t, filepath.Join(root, "_hidden", "x.go"), "package x\n")
	writeFile(t, filepath.Join(root, "testdata", "x.go"), "package x\n")
	writeFile(t, filepath.Join(root, "onlytestdata", "testdata", "x.go"), "package x\n")
	writeFile(t, filepath.Join(root, "file.go"), "package root\n")

	pkgs, err := Packages(root)
	require.NoError(t, err)
	assert.Equal(t, []string{"nested", "runs"}, pkgs)
}

func TestPackagesMissingDir(t *testing.T) {
	t.Parallel()

	_, err := Packages(filepath.Join(t.TempDir(), "absent"))
	require.Error(t, err)
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}
