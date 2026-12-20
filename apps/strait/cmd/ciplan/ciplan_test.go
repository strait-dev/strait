package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func event(t *testing.T, name, payload string) Event {
	t.Helper()
	var e Event
	require.NoError(t, json.Unmarshal([]byte(payload), &e))
	e.Name = name
	return e
}

// pullRequest is a push to a pull request, or with labels the event that added the first of them.
func pullRequest(t *testing.T, head string, draft bool, labels ...string) Event {
	t.Helper()
	e := event(t, "pull_request", prPayload(head, labels...))
	e.PullRequest.Draft = draft
	return e
}

func planned(s selection) []string {
	var jobs []string
	for job, runs := range s.Run {
		if runs {
			jobs = append(jobs, job)
		}
	}
	slices.Sort(jobs)
	return jobs
}

func checked(s selection) []string {
	var checks []string
	for check, runs := range s.Checks {
		if runs {
			checks = append(checks, check)
		}
	}
	slices.Sort(checks)
	return checks
}

var suiteJobs = []string{"unit", "integration", "integration-race", "e2e", "crash", "load", "fuzz", specsJob}

func TestAPullRequestRunsTheFastChecksOfItsPaths(t *testing.T) {
	t.Parallel()
	pr := pullRequest(t, "feature", false)
	tests := map[string]struct {
		changed []string
		jobs    []string
		checks  []string
	}{
		"a Go change": {
			[]string{"apps/strait/internal/queue/claim.go"},
			[]string{"go-changed", "go-lint", "static"},
			[]string{"commits", "docs", "go", "repository", "secrets"},
		},
		"a change of the modules adds the security job": {
			[]string{"apps/strait/go.sum"},
			[]string{"go-changed", "go-lint", "go-security", "static"},
			[]string{"commits", "docs", "go", "repository", "secrets"},
		},
		"a change of a model": {
			[]string{"apps/strait/specs/runs/Runs.tla"},
			[]string{"go-changed", "go-lint", "static"},
			[]string{"commits", "docs", "go", "repository", "secrets"},
		},
		"a dashboard change runs no Go job": {
			[]string{"apps/app/src/main.tsx"},
			[]string{"go-changed", "static"},
			[]string{"commits", "repository", "secrets", "typescript"},
		},
		"a docs change": {
			[]string{"AGENTS.md"},
			[]string{"go-changed", "static"},
			[]string{"commits", "docs", "repository", "secrets"},
		},
		"a compose change": {
			[]string{"docker-compose.base.yml"},
			[]string{"go-changed", "go-lint", "static"},
			[]string{"commits", "compose", "docs", "go", "repository", "secrets"},
		},
		"a CI change runs every fast check": {
			[]string{".github/workflows/lint.yml"},
			[]string{"go-changed", "go-lint", "go-security", "static"},
			[]string{"commits", "compose", "docs", "go", "repository", "secrets", "typescript", "workflows"},
		},
	}
	for name, tc := range tests {
		t.Run("TOOL-080 "+name, func(t *testing.T) {
			t.Parallel()
			s := choose(pr, tc.changed, true, true)
			assert.Equal(t, tc.jobs, planned(s))
			assert.Equal(t, tc.checks, checked(s))
		})
	}

	t.Run("TOOL-080 a change that reaches no unit test runs no unit job", func(t *testing.T) {
		t.Parallel()
		assert.False(t, choose(pr, []string{"apps/app/a.ts"}, true, false).Run["go-changed"])
	})
	t.Run("TOOL-080 a push to a protected branch only writes the caches", func(t *testing.T) {
		t.Parallel()
		s := choose(event(t, "push", `{}`), nil, false, false)
		assert.Equal(t, []string{"cache", "go-lint"}, planned(s))
		assert.Empty(t, checked(s))
	})
	t.Run("TOOL-080 a manual run has every fast check", func(t *testing.T) {
		t.Parallel()
		s := choose(event(t, "workflow_dispatch", `{"inputs":{"suite":"none"}}`), nil, false, false)
		assert.Equal(t, []string{"go-lint", "go-security", "static"}, planned(s))
		assert.Equal(t, []string{"compose", "docs", "go", "repository", "typescript", "workflows"}, checked(s))
	})
}

func TestLabelsAddSuites(t *testing.T) {
	t.Parallel()
	for label, jobs := range map[string][]string{
		"ci:test":        {"unit"},
		"ci:integration": {"integration"},
		"ci:e2e":         {"e2e"},
		"ci:crash":       {"crash"},
		"ci:load":        {"load"},
		"ci:specs":       {specsJob},
		"ci:full":        slices.DeleteFunc(slices.Clone(suiteJobs), func(j string) bool { return j == "integration" }),
	} {
		t.Run("TOOL-080 "+label, func(t *testing.T) {
			t.Parallel()
			s := choose(pullRequest(t, "feature", false, label, "bug"), []string{"apps/app/a.ts"}, true, true)
			for _, job := range suiteJobs {
				assert.Equal(t, slices.Contains(jobs, job), s.Run[job], job)
			}
		})
	}

	t.Run("TOOL-080 a label runs its suite once, and a later event runs none", func(t *testing.T) {
		t.Parallel()
		for _, action := range []string{"synchronize", "reopened", "edited", "opened"} {
			e := pullRequest(t, "feature", false, "ci:full")
			e.Action = action
			s := choose(e, []string{"apps/strait/a.go"}, true, true)
			assert.Equal(t, []string{"go-changed", "go-lint", "static"}, planned(s), action)
		}
	})
	t.Run("TOOL-080 a run that a label started runs the suites of every label", func(t *testing.T) {
		t.Parallel()
		s := choose(pullRequest(t, "feature", false, "ci:load", "ci:crash"), []string{"README.md"}, true, false)
		assert.True(t, s.Run["load"])
		assert.True(t, s.Run["crash"])
		other := pullRequest(t, "feature", false, "bug", "ci:crash")
		assert.False(t, choose(other, []string{"README.md"}, true, false).Run["crash"], "another label asks for nothing")
	})
	t.Run("TOOL-080 a crash label runs 200 kills and skips known failures", func(t *testing.T) {
		t.Parallel()
		s := choose(pullRequest(t, "feature", false, "ci:crash"), nil, true, false)
		assert.Equal(t, Crash{Kills: "200"}, s.Crash)
	})
	t.Run("TOOL-080 the load tests of internal/e2e run once", func(t *testing.T) {
		t.Parallel()
		assert.True(t, choose(pullRequest(t, "feature", false, "ci:load"), nil, true, false).Load.E2E)
		assert.False(t, choose(pullRequest(t, "feature", false, "ci:full"), nil, true, false).Load.E2E)
	})
	t.Run("TOOL-080 the whole unit suite replaces the changed packages", func(t *testing.T) {
		t.Parallel()
		s := choose(pullRequest(t, "feature", false, "ci:test"), []string{"apps/strait/a.go"}, true, true)
		assert.False(t, s.Run["go-changed"])
	})
	t.Run("TOOL-080 a manual run takes the suite as input", func(t *testing.T) {
		t.Parallel()
		s := choose(event(t, "workflow_dispatch", `{"inputs":{"suite":"integration"}}`), nil, false, false)
		assert.True(t, s.Run["integration"])
		assert.False(t, s.Run["crash"])
	})
}

func TestTheReleasePullRequest(t *testing.T) {
	t.Parallel()
	const head = "release-please--branches--master"

	t.Run("TOOL-081 a ready release pull request runs the full suite and every fast check", func(t *testing.T) {
		t.Parallel()
		s := choose(pullRequest(t, head, false), []string{"CHANGELOG.md"}, true, true)
		assert.Empty(t, s.Blocked)
		for job, runs := range s.Run {
			assert.Equal(t, job != "cache" && job != "go-changed" && job != "integration", runs, job)
		}
		for check, runs := range s.Checks {
			assert.True(t, runs, check)
		}
		assert.Equal(t, Crash{Kills: "200", Strict: true, Nightly: true}, s.Crash)
	})
	t.Run("TOOL-081 a draft release pull request runs nothing and cannot pass", func(t *testing.T) {
		t.Parallel()
		s := choose(pullRequest(t, head, true), []string{"CHANGELOG.md"}, true, true)
		assert.Empty(t, planned(s))
		assert.Empty(t, checked(s))
		assert.NotEmpty(t, s.Blocked)
	})
	t.Run("TOOL-081 a fork cannot open a release pull request", func(t *testing.T) {
		t.Parallel()
		fork := event(t, "pull_request",
			`{"repository":{"full_name":"o/r"},"pull_request":{"head":{"ref":"release-please--x","repo":{"full_name":"fork/r"}}}}`)
		assert.False(t, fork.release())
	})
}

func results(plan map[string]bool) map[string]need {
	needs := map[string]need{"plan": {Result: "success"}}
	for job, runs := range plan {
		needs[job] = need{Result: map[bool]string{true: "success", false: "skipped"}[runs]}
	}
	return needs
}

func TestTheGate(t *testing.T) {
	t.Parallel()
	plan := Plan{Run: map[string]bool{"go-lint": true, "crash": false}}

	t.Run("TOOL-082 it passes when every planned job succeeded", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, verdict(io.Discard, plan, results(plan.Run)))
	})

	tests := map[string]struct {
		damage func(map[string]need)
		plan   Plan
		want   string
	}{
		"a failed job":              {func(n map[string]need) { n["go-lint"] = need{"failure"} }, plan, "go-lint ended"},
		"a planned job skipped":     {func(n map[string]need) { n["go-lint"] = need{"skipped"} }, plan, "had to succeed"},
		"a planned job cancelled":   {func(n map[string]need) { n["go-lint"] = need{"cancelled"} }, plan, "had to succeed"},
		"an unplanned job failed":   {func(n map[string]need) { n["crash"] = need{"failure"} }, plan, "crash ended"},
		"a failed plan job":         {func(n map[string]need) { n["plan"] = need{"failure"} }, Plan{}, "the plan job ended"},
		"a skipped plan job":        {func(n map[string]need) { n["plan"] = need{"skipped"} }, Plan{}, "the plan job ended"},
		"a job the gate leaves out": {func(n map[string]need) { delete(n, "crash") }, plan, "not a need"},
		"a job the plan leaves out": {func(n map[string]need) { n["new"] = need{"success"} }, plan, "not in the plan"},
		"a blocked pull request":    {func(map[string]need) {}, Plan{Blocked: "draft", Run: plan.Run}, "draft"},
		"a plan that names no jobs": {func(map[string]need) {}, Plan{}, "no job"},
	}
	for name, tc := range tests {
		t.Run("TOOL-082 it fails on "+name, func(t *testing.T) {
			t.Parallel()
			needs := results(plan.Run)
			tc.damage(needs)
			require.ErrorContains(t, verdict(io.Discard, tc.plan, needs), tc.want)
		})
	}

	t.Run("TOOL-082 the command reads the job outputs as GitHub writes them", func(t *testing.T) {
		t.Parallel()
		args := []string{
			"gate", "-plan", `{"run":{"go-lint":true}}`,
			"-needs", `{"plan":{"result":"success","outputs":{"plan":"x"}},"go-lint":{"result":"success","outputs":{}}}`,
		}
		require.NoError(t, run(t.Context(), args, &bytes.Buffer{}))
		args[2] = ""
		args[4] = `{"plan":{"result":"failure"}}`
		require.ErrorContains(t, run(t.Context(), args, &bytes.Buffer{}), "the plan job ended")
	})
}

func module() graph {
	test := []string{"a_test.go"}
	plain := []goPackage{
		{ImportPath: "strait/internal/domain", Dir: "internal/domain", TestGoFiles: test},
		{ImportPath: "strait/internal/store", Dir: "internal/store", Imports: []string{"strait/internal/domain"}, TestGoFiles: test},
		{ImportPath: "strait/internal/rest", Dir: "internal/rest", Imports: []string{"strait/internal/store"}, TestGoFiles: test},
		{ImportPath: "strait/internal/helper", Dir: "internal/helper", XTestImports: []string{"strait/internal/domain"}, XTestGoFiles: test},
		{ImportPath: "strait/internal/uses", Dir: "internal/uses", Imports: []string{"strait/internal/helper"}, TestGoFiles: test},
		{ImportPath: "strait/migrations", Dir: "migrations", TestGoFiles: test},
		{ImportPath: "strait/internal/docscheck", Dir: "internal/docscheck", TestGoFiles: test},
		{ImportPath: "strait/cmd/strait", Dir: "cmd/strait", Imports: []string{"strait/internal/rest"}},
	}
	tagged := append(slices.Clone(plain), goPackage{ImportPath: "strait/internal/crash", Dir: "internal/crash"})
	return graph{plain: plain, tagged: tagged}
}

func TestAPullRequestTestsTheChangedPackagesAndTheirImporters(t *testing.T) {
	t.Parallel()
	g := module()
	tests := map[string]struct {
		changed []string
		want    []string
	}{
		"importers and the tests that import them": {
			[]string{"apps/strait/internal/domain/run.go"},
			[]string{"strait/internal/rest", "strait/internal/domain", "strait/internal/helper", "strait/internal/store"},
		},
		"an embedded file": {
			[]string{"apps/strait/migrations/000001_a.up.sql"},
			[]string{"strait/migrations"},
		},
		"a package with only tagged files": {
			[]string{"apps/strait/internal/crash/stack.go"},
			[]string{},
		},
		"test data": {
			[]string{"apps/strait/internal/rest/testdata/a/b.json"},
			[]string{"strait/internal/rest"},
		},
		"a markdown file": {
			[]string{"apps/strait/internal/rest/README.md"},
			[]string{},
		},
		"a dashboard file": {[]string{"apps/app/a.ts"}, []string{"strait/internal/docscheck"}},
		"go.mod":           {[]string{"apps/strait/go.mod"}, g.tested()},
		"a Go file of a package that is gone": {
			[]string{"apps/strait/internal/gone/a.go"},
			g.tested(),
		},
	}
	for name, tc := range tests {
		t.Run("TOOL-083 "+name, func(t *testing.T) {
			t.Parallel()
			assert.ElementsMatch(t, tc.want, g.affected(tc.changed))
		})
	}

	t.Run("TOOL-083 the integration packages are those with a test only that build holds", func(t *testing.T) {
		t.Parallel()
		with := []goPackage{
			{ImportPath: "strait/internal/domain", TestGoFiles: []string{"a_test.go"}},
			{ImportPath: "strait/internal/store", TestGoFiles: []string{"a_test.go", "db_integration_test.go"}},
		}
		assert.Equal(t, []string{"strait/internal/store"}, integrationPackages(g.plain, with))
	})
}

func TestEveryFuzzTargetIsFuzzed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, content string) {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(name)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
	}
	write("a/a_test.go", "package a\nimport \"testing\"\nfunc FuzzOne(f *testing.F) {}\nfunc FuzzNotAFuzz(t *testing.T) {}\n")
	write("a/b_test.go", "//go:build integration\n\npackage a\nimport \"testing\"\nfunc FuzzTwo(f *testing.F) {}\n")
	write("a/c_test.go", "//go:build !integration\n\npackage a\nimport \"testing\"\nfunc FuzzThree(f *testing.F) {}\n")
	write("a/testdata/d_test.go", "not Go")

	targets, err := fuzzTargets(dir)
	require.NoError(t, err)

	t.Run("TOOL-085 a target is found with the tag it needs", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, []Target{{"./a", "FuzzOne", "-"}, {"./a", "FuzzTwo", "integration"}, {"./a", "FuzzThree", "-"}}, targets)
	})
	t.Run("TOOL-085 a target no job can build is an error", func(t *testing.T) {
		t.Parallel()

		write("b/a_test.go", "//go:build nightmare\n\npackage b\nimport \"testing\"\nfunc FuzzHidden(f *testing.F) {}\n")
		_, err := fuzzTargets(dir)
		require.ErrorContains(t, err, "no fuzz job builds")
	})
	once := func(t *testing.T, targets []Target, seconds int) {
		t.Helper()
		count := len(targets)
		seen := make(map[Target]int)
		shards := fuzzShards(targets)
		assert.Len(t, shards, fuzzJobs)
		for _, shard := range shards {
			// A full job shortens every target instead of running longer.
			assert.Equal(t, min(seconds, fuzzJobSeconds*fuzzAtOnce/len(shard.Targets)), shard.Seconds, shard.Name)
			assert.LessOrEqual(t, len(shard.Targets)*shard.Seconds/fuzzAtOnce, fuzzJobSeconds, shard.Name)
			for _, target := range shard.Targets {
				seen[target]++
			}
		}
		assert.Len(t, seen, count)
		for target := range maps.Keys(seen) {
			assert.Equal(t, 1, seen[target], target)
		}
	}
	t.Run("TOOL-085 every target of the repository is fuzzed for up to 30 s in one shard", func(t *testing.T) {
		t.Parallel()
		all, err := fuzzTargets("../..")
		require.NoError(t, err)
		require.NotEmpty(t, all)
		once(t, all, fuzzSeconds)
	})
	t.Run("TOOL-085 more targets get less time instead of longer jobs", func(t *testing.T) {
		t.Parallel()
		many := make([]Target, 600)
		for i := range many {
			many[i] = Target{Package: "./p", Name: fmt.Sprintf("Fuzz%d", i), Tags: "-"}
		}
		once(t, many, fuzzJobSeconds*fuzzAtOnce/200)
	})
}

func TestTheImagesPublishOnlyForAReleaseThatPassed(t *testing.T) {
	t.Parallel()
	const ref = "release-please--branches--master"
	merged := "2026-12-11T00:00:00Z"
	var release pull
	release.MergedAt, release.MergeCommitSHA = &merged, "tagged"
	release.Head.SHA, release.Head.Ref, release.Head.Repo.FullName = "head", ref, "o/r"

	t.Run("TOOL-087 the release head is the merged release pull request of the tag", func(t *testing.T) {
		t.Parallel()
		sha, branch, err := releaseHead([]pull{release}, "tagged", "o/r")
		require.NoError(t, err)
		assert.Equal(t, []string{"head", ref}, []string{sha, branch})
	})
	t.Run("TOOL-087 a tag on any other commit is refused", func(t *testing.T) {
		t.Parallel()
		other := release
		other.Head.Ref = "feature"
		fork := release
		fork.Head.Repo.FullName = "fork/r"
		open := release
		open.MergedAt = nil
		_, _, err := releaseHead([]pull{other, fork, open}, "tagged", "o/r")
		require.ErrorContains(t, err, "not the merge of a release pull request")
	})

	runsFrom := func(branch, repo string) workflowRuns {
		var w workflowRuns
		require.NoError(t, json.Unmarshal(fmt.Appendf(nil,
			`{"workflow_runs":[{"event":"pull_request","head_branch":%q,"head_repository":{"full_name":%q},"check_suite_id":7}]}`,
			branch, repo), &w))
		return w
	}
	runs := func(branch string) workflowRuns { return runsFrom(branch, "o/r") }
	check := func(id, suite int, name, conclusion string) string {
		return fmt.Sprintf(`{"id":%d,"name":%q,"status":"completed","conclusion":%q,"app":{"slug":"github-actions"},"check_suite":{"id":%d}}`,
			id, name, conclusion, suite)
	}
	checks := func(entries ...string) checkRuns {
		var c checkRuns
		require.NoError(t, json.Unmarshal([]byte(`{"check_runs":[`+strings.Join(entries, ",")+`]}`), &c))
		return c
	}

	t.Run("TOOL-087 the newest gate of the release branch decides", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, releaseVerdict(runs(ref), checks(check(1, 7, gateCheck, "failure"), check(2, 7, gateCheck, "success")), ref, "o/r"))
		require.ErrorContains(t,
			releaseVerdict(runs(ref), checks(check(2, 7, gateCheck, "failure"), check(1, 7, gateCheck, "success")), ref, "o/r"),
			"is failure")
	})
	t.Run("TOOL-087 a gate of another branch or another name does not count", func(t *testing.T) {
		t.Parallel()
		require.ErrorContains(t, releaseVerdict(runs("feature"), checks(check(1, 7, gateCheck, "success")), ref, "o/r"), "is missing")
		require.ErrorContains(t, releaseVerdict(runs(ref), checks(check(1, 8, gateCheck, "success")), ref, "o/r"), "is missing")
		require.ErrorContains(t, releaseVerdict(runs(ref), checks(check(1, 7, "ci-gate-manual", "success")), ref, "o/r"), "is missing")
	})

	t.Run("TOOL-150 a green gate of a fork's branch of the same name does not count", func(t *testing.T) {
		t.Parallel()
		green := checks(check(1, 7, gateCheck, "success"))
		require.ErrorContains(t, releaseVerdict(runsFrom(ref, "fork/r"), green, ref, "o/r"), "is missing")
		require.ErrorContains(t, releaseVerdict(runsFrom(ref, ""), green, ref, "o/r"), "is missing")
	})

	commitOf := func(tree string) commit {
		var c commit
		c.Commit.Tree.SHA = tree
		return c
	}
	t.Run("TOOL-142 the tag must hold exactly what the release head held", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, releaseTree(commitOf("aaa"), commitOf("aaa")))
		require.ErrorContains(t, releaseTree(commitOf("bbb"), commitOf("aaa")), "the full suite did not run")
		require.ErrorContains(t, releaseTree(commitOf(""), commitOf("")), "the full suite did not run")
	})
	t.Run("TOOL-142 a green gate does not publish a tag with later commits", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		file := func(name, content string) string {
			path := filepath.Join(dir, name)
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
			return path
		}
		args := []string{
			"release-gate", "-ref", ref, "-repo", "o/r",
			"-runs", file("runs.json", fmt.Sprintf(
				`{"workflow_runs":[{"event":"pull_request","head_branch":%q,"head_repository":{"full_name":"o/r"},"check_suite_id":7}]}`, ref)),
			"-checks", file("checks.json", `{"check_runs":[`+check(1, 7, gateCheck, "success")+`]}`),
			"-head", file("head.json", `{"commit":{"tree":{"sha":"tested"}}}`),
			"-tagged",
		}
		same := file("same.json", `{"sha":"x","commit":{"tree":{"sha":"tested"}}}`)
		later := file("later.json", `{"sha":"y","commit":{"tree":{"sha":"with-a-refactor"}}}`)
		require.NoError(t, run(t.Context(), append(slices.Clone(args), same), &bytes.Buffer{}))
		require.ErrorContains(t, run(t.Context(), append(slices.Clone(args), later), &bytes.Buffer{}), "with-a-refactor")
	})
}

// A release pull request that lacks a commit of its base would pass the suite and
// then publish nothing: the tag holds files the head did not.
func TestAReleasePullRequestBehindItsBaseIsBlocked(t *testing.T) {
	t.Parallel()
	release := pullRequest(t, "release-please--branches--master", false)

	t.Run("TOOL-164 a merge commit with other files than the head blocks the gate and runs nothing", func(t *testing.T) {
		t.Parallel()
		s := choose(release, nil, false, false)
		require.NoError(t, s.upToDate(release, "merged", "head"))
		assert.Equal(t, staleRelease, s.Blocked)
		assert.Empty(t, planned(s))
		assert.Empty(t, checked(s))
		err := verdict(io.Discard, Plan{Blocked: s.Blocked, Run: s.Run}, map[string]need{planJob: {Result: resultSuccess}})
		require.EqualError(t, err, staleRelease)
	})

	t.Run("TOOL-164 a head that holds its base runs the full suite", func(t *testing.T) {
		t.Parallel()
		s := choose(release, nil, false, false)
		require.NoError(t, s.upToDate(release, "same", "same"))
		assert.Empty(t, s.Blocked)
		assert.True(t, s.Run["unit"])
	})

	t.Run("TOOL-164 a release pull request with no trees fails the plan", func(t *testing.T) {
		t.Parallel()
		s := choose(release, nil, false, false)
		require.Error(t, s.upToDate(release, "", "head"))
		require.Error(t, s.upToDate(release, "merged", ""))
	})

	t.Run("TOOL-164 another pull request may be behind", func(t *testing.T) {
		t.Parallel()
		pr := pullRequest(t, "feature", false)
		s := choose(pr, nil, false, false)
		require.NoError(t, s.upToDate(pr, "merged", "head"))
		assert.Empty(t, s.Blocked)
	})

	t.Run("TOOL-164 the plan job reads both trees of the merge commit", func(t *testing.T) {
		t.Parallel()
		plan := jobBlocks(t, repoFile(t, ".github/workflows/ci.yml"))[planJob]
		assert.Contains(t, plan, "fetch-depth: 2\n")
		assert.Contains(t, plan, `merge_tree="$(git rev-parse 'HEAD^{tree}')"`)
		assert.Contains(t, plan, `head_tree="$(git rev-parse 'HEAD^2^{tree}')"`)
		assert.Contains(t, plan, `args+=(-merge-tree "$merge_tree" -head-tree "$head_tree")`)
	})
}

func TestAFullRunRunsTheIntegrationSuiteOnce(t *testing.T) {
	t.Parallel()

	for name, e := range map[string]Event{
		"the release pull request":   pullRequest(t, "release-please--branches--master", false),
		"ci:full":                    pullRequest(t, "feature", false, "ci:full"),
		"ci:full and ci:integration": pullRequest(t, "feature", false, "ci:full", "ci:integration"),
		"a manual full run":          event(t, "workflow_dispatch", `{"inputs":{"suite":"full"}}`),
	} {
		t.Run("TOOL-166 "+name+" runs it under the race detector alone", func(t *testing.T) {
			t.Parallel()
			s := choose(e, nil, false, false)
			assert.True(t, s.Run["integration-race"])
			assert.False(t, s.Run["integration"])
			assert.False(t, s.Load.E2E, "the race shards run the load tests of internal/e2e")
		})
	}

	t.Run("TOOL-166 no integration test is left out of a race build", func(t *testing.T) {
		t.Parallel()
		excluded := regexp.MustCompile(`(?m)^//go:build .*!race`)
		require.NoError(t, filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			assert.NotRegexp(t, excluded, string(data), path)
			return nil
		}))
	})
}
