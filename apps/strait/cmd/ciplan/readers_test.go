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
			"apps/strait/docs/contributing/local-setup.md", "apps/strait/docs/contributing/releases.md",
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

	t.Run("TOOL-145 the CI and testing pages run the tests that hold them to the workflows", func(t *testing.T) {
		t.Parallel()
		for _, file := range []string{ciDoc, testingDoc} {
			require.FileExists(t, "../../../../"+file)
			affected := g.affected([]string{file})
			assert.Equal(t, []string{ciplanPkg}, affected, file)
			s := choose(pr, []string{file}, true, len(affected) > 0)
			assert.Equal(t, []string{"go-changed", "static"}, planned(s), file)
			assert.True(t, s.Checks["docs"], file)
		}
	})
	t.Run("TOOL-145 every page a unit test loads has a reader", func(t *testing.T) {
		t.Parallel()
		for _, file := range loadedDocs {
			assert.NotEmpty(t, g.affected([]string{file}), file)
		}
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
		"apps/strait/deadcode.allow":                        {"strait/cmd/ciplan"},
		"lefthook.yml":                                      {"strait/internal/api"},
		"apps/app/src/lib/a.ts":                             append([]string{"strait/cmd/strait"}, scans...),
		"apps/app/Dockerfile":                               append([]string{"strait/cmd/strait"}, scans...),
		"apps/docs/configuration/environment-variables.mdx": {"strait/internal/config"},
		"apps/docs/operations/leader-gap.mdx":               {"strait/internal/telemetry"},
		"apps/docs/api-reference/openapi.json":              {"strait/scripts/dump-openapi"},
		"apps/docs/reference/worker-protocol.mdx":           {"strait/cmd/protocompat"},
		"apps/strait/testdata/protocol/baseline.binpb":      {"strait/cmd/protocompat", "strait/internal/workers/protocol"},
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

func TestAnyPathReachesTheJobsThatReadIt(t *testing.T) {
	t.Parallel()

	for name, file := range map[string]string{
		"a non-ASCII file name": "apps/strait/internal/queue/réclame.go",
		"a spaced file name":    "apps/strait/internal/queue/claim copy.go",
	} {
		t.Run("TOOL-147 "+name+" runs the Go jobs", func(t *testing.T) {
			t.Parallel()
			plan, _ := planFor(t, "pull_request", prPayload("feature"), file)
			for _, job := range []string{"go-lint", "go-security", "go-changed", "static"} {
				assert.True(t, plan.Run[job], job)
			}
			assert.Contains(t, plan.Changed, "strait/internal/queue")
		})
	}

	t.Run("TOOL-147 the plan job lists the changed files with NUL ends", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, repoFile(t, ".github/workflows/ci.yml"), "git diff --name-only --no-renames -z HEAD^1 HEAD ")
		assert.Equal(t, []string{"a b.go", "é.go", "new\nline"}, changedFiles([]byte("a b.go\x00é.go\x00new\nline\x00")))
		assert.Empty(t, changedFiles(nil))
	})
}

func TestModuleFilesOfNoPackageReachTheirTests(t *testing.T) {
	t.Parallel()
	g := moduleGraph(t)
	pr := pullRequest(t, "feature", false)

	for file, want := range map[string][]string{
		"apps/strait/monitoring/prometheus-rules.yaml":     {"strait/internal/docscheck", "strait/internal/telemetry"},
		"apps/strait/monitoring/grafana/audit-events.json": {"strait/internal/docscheck", "strait/internal/telemetry"},
		"apps/strait/specs/common/RunFSM.tla":              {"strait/internal/docscheck", "strait/internal/domain"},
		"apps/strait/testdata/signing-vectors.json":        {"strait/internal/crypto"},
	} {
		t.Run("TOOL-162 a change to "+file+" runs the tests that read it", func(t *testing.T) {
			t.Parallel()
			require.FileExists(t, "../../../../"+file)
			affected := g.affected([]string{file})
			assert.Equal(t, want, affected)
			assert.True(t, choose(pr, []string{file}, true, len(affected) > 0).Run["go-changed"])
		})
	}

	t.Run("TOOL-162 a module file that nothing claims runs every unit test", func(t *testing.T) {
		t.Parallel()
		for _, file := range []string{"apps/strait/testdata/new-fixture.json", "apps/strait/new-folder/data.yaml"} {
			assert.Equal(t, g.tested(), g.affected([]string{file}), file)
		}
	})

	t.Run("TOOL-163 a change to the allowed imports table runs the test that compares it", func(t *testing.T) {
		t.Parallel()
		require.FileExists(t, "../../../../"+importsDoc)
		affected := g.affected([]string{importsDoc})
		assert.Equal(t, []string{"strait/internal/depguardcheck"}, affected)
		s := choose(pr, []string{importsDoc}, true, len(affected) > 0)
		assert.ElementsMatch(t, []string{"static", "go-changed"}, planned(s))
	})
}
