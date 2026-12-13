package docscheck

import (
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTOOL060_ReadmesMatchTheCode is the README check: every package under
// internal/ has a README.md, and the READMEs and the root documents name only
// Go names that exist and link only to files and headings that exist.
func TestTOOL060_ReadmesMatchTheCode(t *testing.T) {
	t.Parallel()

	internalDir, err := filepath.Abs("..")
	require.NoError(t, err)
	moduleDir := filepath.Dir(internalDir)
	repoDir := filepath.Dir(filepath.Dir(moduleDir))

	t.Run("every package has a README titled after it", func(t *testing.T) {
		t.Parallel()
		pkgs, err := GoPackages(internalDir)
		require.NoError(t, err)
		require.Contains(t, pkgs, "docscheck", "package discovery must find this package")

		for _, pkg := range pkgs {
			content, err := os.ReadFile(filepath.Join(internalDir, filepath.FromSlash(pkg), "README.md"))
			if err != nil {
				assert.Failf(t, "no README", "internal/%s has Go files, so it needs a README.md: %v", pkg, err)
				continue
			}
			title, _, err := headings(string(content))
			require.NoError(t, err)
			assert.Equal(t, "# "+path.Base(pkg), title, "first heading of internal/%s/README.md", pkg)
		}
	})

	t.Run("the names and links they give exist", func(t *testing.T) {
		t.Parallel()
		docs := []string{
			filepath.Join(repoDir, "README.md"),
			filepath.Join(repoDir, "ARCHITECTURE.md"),
			filepath.Join(repoDir, "GLOSSARY.md"),
			filepath.Join(moduleDir, "README.md"),
		}
		for _, dir := range []string{internalDir, filepath.Join(moduleDir, "cmd")} {
			require.NoError(t, walkFiles(dir, func(p string) error {
				if filepath.Base(p) == "README.md" {
					docs = append(docs, p)
				}
				return nil
			}))
		}
		idx, err := NewIndex(moduleDir, repoDir)
		require.NoError(t, err)

		for _, doc := range docs {
			content, err := os.ReadFile(doc)
			require.NoError(t, err)
			problems := append(idx.CheckSymbols(string(content)), CheckLinks(doc, string(content))...)
			name, err := filepath.Rel(repoDir, doc)
			require.NoError(t, err)
			assert.Empty(t, problems, "%s:\n  %s", name, strings.Join(problems, "\n  "))
		}
	})
}

func TestTOOL060_CheckSymbols(t *testing.T) {
	t.Parallel()

	module := t.TempDir()
	writeFile(t, filepath.Join(module, "runs", "runs.go"), `//go:build crash

package runs

import "github.com/redis/go-redis/v9"

type base struct{ ID string }

type Run struct {
	base
	Status string
}

func New() *Run      { _ = redis.Nil; return nil }
func (r *Run) Done() {}
`)
	repo := t.TempDir()
	writeFile(t, filepath.Join(repo, "monitoring", "rules.yml"), "groups:\n  - alert: QueueStuck\n")
	writeFile(t, filepath.Join(repo, "Makefile"), "")
	idx, err := NewIndex(module, repo)
	require.NoError(t, err)

	tests := []struct {
		name    string
		content string
		want    []string
	}{
		{
			name:    "declared names pass, under any build tag",
			content: "`New`, `runs.New()`, `*runs.Run`, `Run.Status`, `Run{}`, `runs.Done`",
		},
		{name: "a member of an embedded type passes", content: "`Run.ID` and `runs.Run.ID`"},
		{name: "a name from an imported package passes", content: "`redis.Nil`"},
		{name: "a repository file and an alert name pass", content: "`Makefile` and `QueueStuck`"},
		{name: "a wildcard that matches a prefix passes", content: "`Do*` and `runs.Ne*`"},
		{
			name:    "spans that are not Go names are not checked",
			content: "`run_parked`, `GRPC_ENABLED`, `queued`, `X-Strait-Signature`, `Gone Away`",
		},
		{name: "fenced code is not checked", content: "```go\nx := `Gone`\n```\n"},
		{
			name:    "a missing name fails once",
			content: "`Gone` then `Gone` again",
			want:    []string{"names `Gone`, which is not in the code"},
		},
		{
			name:    "a missing member of a package or type fails",
			content: "`runs.Gone`, `Run.Gone`",
			want: []string{
				"names `runs.Gone`, which is not in the code",
				"names `Run.Gone`, which is not in the code",
			},
		},
		{
			name:    "a wildcard that matches nothing fails",
			content: "`Gone*`",
			want:    []string{"names `Gone*`, which is not in the code"},
		},
		{
			name:    "a span wrapped across lines is read",
			content: "see `Gone(ctx,\nid)`",
			want:    []string{"names `Gone(ctx, id)`, which is not in the code"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, idx.CheckSymbols(tt.content))
		})
	}
}

func TestTOOL060_CheckLinks(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	doc := filepath.Join(root, "pkg", "README.md")
	writeFile(t, doc, "# pkg\n\n## How it works\n")
	writeFile(t, filepath.Join(root, "other.md"), "# Other\n\n## The `claim` lease\n")

	tests := []struct {
		name    string
		content string
		want    []string
	}{
		{
			name:    "files, headings and external links pass",
			content: "[a](../other.md) [b](../other.md#the-claim-lease) [c](#how-it-works) [d](https://example.com/x)",
		},
		{name: "a link in code is not checked", content: "`[a](gone.md)`\n\n```text\n[b](gone.md)\n```\n"},
		{
			name:    "a missing file fails",
			content: "[a](gone.md)",
			want:    []string{`link "gone.md" does not resolve`},
		},
		{
			name:    "a missing heading fails",
			content: "[a](../other.md#gone) [b](#gone)",
			want: []string{
				`link "../other.md#gone" has no matching heading`,
				`link "#gone" has no matching heading`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, CheckLinks(doc, tt.content))
		})
	}
}

func TestTOOL060_GoPackages(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeFile(t, filepath.Join(root, "runs", "runs.go"), "package runs\n")
	writeFile(t, filepath.Join(root, "runs", "runs_test.go"), "package runs\n")
	writeFile(t, filepath.Join(root, "api", "grpc", "server.go"), "package grpc\n")
	writeFile(t, filepath.Join(root, "docsonly", "README.md"), "# docsonly\n")
	writeFile(t, filepath.Join(root, "runs", "testdata", "x.go"), "package x\n")

	pkgs, err := GoPackages(root)
	require.NoError(t, err)
	assert.Equal(t, []string{"api/grpc", "runs"}, pkgs)
}
