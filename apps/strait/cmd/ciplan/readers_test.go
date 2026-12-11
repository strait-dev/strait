package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// moduleGraph is the real package graph, so that a reader naming a package that
// is gone or has no unit test fails here instead of selecting nothing.
func moduleGraph(t *testing.T) graph {
	t.Helper()
	g, err := loadGraph(t.Context(), "../..")
	require.NoError(t, err)
	return g
}

func TestMarkdownStartsNoGoJob(t *testing.T) {
	t.Parallel()
	g := moduleGraph(t)
	pr := pullRequest(t, "feature", false)

	t.Run("TOOL-145 every markdown file is a docs input and reaches no unit test", func(t *testing.T) {
		t.Parallel()
		for _, file := range []string{
			"README.md", "AGENTS.md", "SELFHOST.md", "CONTRIBUTING.md", "apps/app/README.md",
			"packages/configs/README.md", "apps/strait/internal/queue/README.md",
			"apps/strait/docs/testing.md",
		} {
			affected := g.affected([]string{file})
			assert.Empty(t, affected, file)
			s := choose(pr, []string{file}, true, len(affected) > 0)
			assert.True(t, s.Checks["docs"], file)
			assert.Equal(t, []string{"static"}, planned(s), file)
		}
	})

	t.Run("TOOL-145 a page of apps/docs starts a Go job only when a test loads it", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, g.affected([]string{"apps/docs/concepts/jobs.mdx", "apps/docs/docs.json"}))
		assert.Equal(t, []string{"strait/internal/webhook"}, g.affected([]string{"apps/docs/concepts/webhooks.mdx"}))
		assert.Equal(t, []string{"strait/internal/api"}, g.affected([]string{"apps/docs/examples/requests/trigger-run.json"}))
		s := choose(pr, []string{"apps/docs/concepts/jobs.mdx"}, true, false)
		assert.Equal(t, []string{"static"}, planned(s))
		assert.True(t, s.Checks["docs"])
	})

	t.Run("TOOL-145 markdown test data runs its package", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, g.affected([]string{"apps/strait/internal/domain/testdata/run_state_moves.md"}), "strait/internal/domain")
	})
}

func TestEveryReaderNamesATestedPackage(t *testing.T) {
	t.Parallel()
	g := moduleGraph(t)
	tested := g.tested()
	scans := []string{"strait/internal/docscheck", "strait/internal/events"}
	pr := pullRequest(t, "feature", false)

	for file, want := range map[string][]string{
		"release-please-config.json":                        {"strait/cmd/ciplan"},
		"lefthook.yml":                                      {"strait/internal/api"},
		"apps/app/src/lib/a.ts":                             append([]string{"strait/cmd/strait"}, scans...),
		"apps/app/Dockerfile":                               append([]string{"strait/cmd/strait"}, scans...),
		"apps/docs/configuration/environment-variables.mdx": {"strait/internal/config"},
		"apps/docs/api-reference/openapi.json":              {"strait/scripts/dump-openapi"},
		"packages/billing/src/a.ts":                         scans,
		"scripts/sbom-diff.sh":                              scans,
	} {
		t.Run("TOOL-146 a change to "+file+" runs the tests that read it", func(t *testing.T) {
			t.Parallel()
			affected := g.affected([]string{file})
			assert.Equal(t, want, affected)
			assert.True(t, choose(pr, []string{file}, true, len(affected) > 0).Run["go-changed"])
		})
	}

	t.Run("TOOL-146 every package a reader names has unit tests", func(t *testing.T) {
		t.Parallel()
		for _, r := range readers {
			for _, name := range r.packages {
				assert.Contains(t, tested, name)
			}
		}
	})
}
