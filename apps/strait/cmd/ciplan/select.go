package main

import (
	"errors"
	"maps"
	"slices"
	"strings"
)

// Event is the part of a GitHub event payload the plan reads.
type Event struct {
	// Name is the event name, such as pull_request. The payload does not hold it.
	Name string `json:"-"`
	// Action is what happened to the pull request, such as synchronize for a push.
	Action string `json:"action"`
	// Label is the one a labeled event added.
	Label label `json:"label"`

	PullRequest *struct {
		Draft  bool    `json:"draft"`
		Labels []label `json:"labels"`
		Head   struct {
			Ref  string     `json:"ref"`
			Repo repository `json:"repo"`
		} `json:"head"`
	} `json:"pull_request"`
	Repository repository `json:"repository"`
	// Inputs are the inputs of a manual run.
	Inputs struct {
		Suite string `json:"suite"`
	} `json:"inputs"`
}

type label struct {
	Name string `json:"name"`
}

type repository struct {
	FullName string `json:"full_name"`
}

// releaseBranch starts the head branch of every release-please pull request.
const releaseBranch = "release-please--"

// draftRelease is why a draft release pull request runs nothing and fails the
// gate: its result must never let it merge.
const draftRelease = "the release pull request is a draft: mark it ready for review to run the full suite"

// staleRelease is why a release pull request that lacks commits of its base runs
// nothing: the suite would pass on files that no tag holds, and publishing
// refuses a tag that differs from the tested head.
const staleRelease = "the release pull request is behind its base branch: update its branch, " +
	"which the release-please workflow does on every push, and mark it ready again"

// release reports whether the event is the release pull request. A fork cannot
// open one: its head is another repository.
func (e Event) release() bool {
	return e.Name == eventPullRequest && e.PullRequest != nil &&
		strings.HasPrefix(e.PullRequest.Head.Ref, releaseBranch) &&
		e.PullRequest.Head.Repo.FullName == e.Repository.FullName
}

// suiteLabel starts the name of every label that asks for a suite.
const suiteLabel = "ci:"

// asks reports whether the event asks for a suite by label or by manual input.
// Labels ask when one of them is added and not on a later push, so a suite runs
// once for each request. All suite labels count then, because two labels added
// together start two runs and the second cancels the first.
func (e Event) asks(suite string) bool {
	if e.Inputs.Suite == suite {
		return true
	}
	if e.PullRequest == nil || e.Action != "labeled" || !strings.HasPrefix(e.Label.Name, suiteLabel) {
		return false
	}
	return slices.Contains(e.PullRequest.Labels, label{Name: suiteLabel + suite})
}

// selection is which jobs of ci.yml run and how the suites run.
type selection struct {
	Blocked string
	// Run holds every job of ci.yml but plan and ci-gate. A job that is true
	// must succeed for the gate to pass.
	Run map[string]bool
	// Checks holds every part of the static job.
	Checks map[string]bool
	Crash  Crash
	Load   Load
}

// Load is how the load workflow runs when ci.yml calls it.
type Load struct {
	// E2E runs the load tests of internal/e2e. The integration shards run them
	// too, race or not, so a run that has those does not run them twice.
	E2E bool `json:"e2e"`
}

// Crash is how the crash workflow runs when ci.yml calls it.
type Crash struct {
	Kills string `json:"kills"`
	// Strict runs the known failures instead of skipping them.
	Strict bool `json:"strict"`
	// Nightly adds the shards marked nightly in .github/crash-shards.json.
	Nightly bool `json:"nightly"`
	// Jobs are the job numbers of that file the run starts.
	Jobs []int `json:"jobs"`
}

// releaseKills is the kill count per test on a pull request, release included.
// The long check runs 1,000, with a manual run of the crash workflow.
const releaseKills = "200"

// choose decides what runs. changed lists the files of the pull request from the
// repository root; known is false when there is no such list, and then every
// fast check runs. changedTests reports whether the changed files reach a
// package that has unit tests.
//
//nolint:cyclop,gocyclo,maintidx // the rules for what runs are read together
func choose(e Event, changed []string, known, changedTests bool) selection {
	release := e.release()
	full := release || e.asks("full")
	pr, push := e.Name == eventPullRequest, e.Name == "push"
	suite := func(name string) bool { return full || e.asks(name) }

	// A change to CI itself runs every fast check.
	everything := !pr || !known || full || anyOf(changed, under(".github/"))
	touches := func(match func(string) bool) bool { return everything || anyOf(changed, match) }

	goCode := touches(isGoInput)
	checks := map[string]bool{
		"secrets":     pr,
		"commits":     pr,
		"workflows":   everything,
		"compose":     touches(isComposeInput),
		"go":          goCode,
		"docs":        goCode || touches(isDocsInput),
		"typescript":  touches(isTypeScriptInput),
		"trivyignore": full,
		// The scan of every tracked file reads Markdown and workflows too, so it
		// runs whatever changed.
		"repository": true,
	}
	run := map[string]bool{
		"static":  slices.Contains(slices.Collect(maps.Values(checks)), true),
		"go-lint": goCode,
		// golangci-lint runs gosec on every Go change. What this job adds depends
		// on the modules.
		"go-security": touches(isModuleInput),
		"go-changed":  pr && !suite("test") && changedTests,
		"unit":        suite("test"),
		// A full run has the race shards, which run the same tests: no test file
		// is left out of a race build.
		integrationSuite:   suite(integrationSuite) && !full,
		"integration-race": full,
		"e2e":              suite("e2e"),
		"crash":            suite("crash"),
		"load":             suite("load"),
		"fuzz":             full,
		"cache":            push,
		specsJob:           suite(specsJob),
	}
	if push {
		// The pull request passed these checks. A push to a protected branch writes
		// what later pull requests restore: the build caches and the one of the linter.
		clear(checks)
		run["static"], run["go-security"] = false, false
	}
	s := selection{
		Run:    run,
		Checks: checks,
		Crash:  Crash{Kills: releaseKills, Strict: release, Nightly: full},
		Load:   Load{E2E: !run[integrationSuite] && !run["integration-race"]},
	}
	if release && e.PullRequest.Draft {
		s.block(draftRelease)
	}
	return s
}

// block runs nothing and makes the gate fail with reason.
func (s *selection) block(reason string) {
	s.Blocked = reason
	for job := range s.Run {
		s.Run[job] = false
	}
	for check := range s.Checks {
		s.Checks[check] = false
	}
}

// upToDate blocks a release pull request whose merge commit holds other files
// than its head, which is how it looks when the base has moved on.
func (s *selection) upToDate(e Event, mergeTree, headTree string) error {
	if !e.release() || s.Blocked != "" {
		return nil
	}
	if mergeTree == "" || headTree == "" {
		return errors.New("a release pull request needs -merge-tree and -head-tree")
	}
	if mergeTree != headTree {
		s.block(staleRelease)
	}
	return nil
}

func anyOf(paths []string, match func(string) bool) bool { return slices.ContainsFunc(paths, match) }

func under(prefixes ...string) func(string) bool {
	return func(path string) bool {
		return slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(path, prefix) })
	}
}

func oneOf(path string, names ...string) bool { return slices.Contains(names, path) }

// isGoInput reports whether a file can change what the Go jobs find. Markdown is
// left to the docs checks.
func isGoInput(path string) bool {
	if strings.HasSuffix(path, ".md") {
		return false
	}
	return under("apps/strait/", "packages/configs/")(path) || isComposeInput(path) ||
		oneOf(path, "Makefile", ".env.example", ".env.selfhost.example", "packages/scripts/selfhost-init.sh")
}

// isModuleInput reports whether a file can change what govulncheck and the
// license check find without a change of code.
func isModuleInput(path string) bool {
	return oneOf(path, "apps/strait/go.mod", "apps/strait/go.sum", "apps/strait/scripts/check-licenses.sh")
}

func isComposeInput(path string) bool {
	return strings.HasPrefix(base(path), "docker-compose") || under("packages/configs/")(path) ||
		oneOf(path, ".env.selfhost.example")
}

func isTypeScriptInput(path string) bool {
	return under("apps/app/", "apps/docs/", "packages/")(path) || strings.HasPrefix(path, "tsconfig") ||
		oneOf(path, "biome.json", "turbo.json", "package.json", "bun.lock", "bunfig.toml", "knip.json", "doctor.config.ts")
}

func isDocsInput(path string) bool {
	return strings.HasSuffix(path, ".md") || under("apps/docs/", "apps/strait/docs/")(path)
}

func base(path string) string { return path[strings.LastIndex(path, "/")+1:] }
