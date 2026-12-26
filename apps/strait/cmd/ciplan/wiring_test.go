package main

import (
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

// The tests here hold the workflows to what the planner and the gate assume.
// They read the files as text: the repository indents job names by two spaces.

func repoFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", path))
	require.NoError(t, err)
	return string(data)
}

func workflows(t *testing.T) map[string]string {
	t.Helper()
	paths, err := filepath.Glob("../../../../.github/workflows/*.yml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	files := make(map[string]string, len(paths))
	for _, path := range paths {
		name := filepath.Base(path)
		files[name] = repoFile(t, ".github/workflows/"+name)
	}
	return files
}

var jobLine = regexp.MustCompile(`(?m)^ {2}([\w-]+):\n`)

// jobBlocks returns the jobs of a workflow by name, each with its own text.
func jobBlocks(t *testing.T, workflow string) map[string]string {
	t.Helper()
	_, body, found := strings.Cut(workflow, "\njobs:\n")
	require.True(t, found, "no jobs")
	names := jobLine.FindAllStringSubmatchIndex(body, -1)
	jobs := make(map[string]string, len(names))
	for i, m := range names {
		end := len(body)
		if i+1 < len(names) {
			end = names[i+1][0]
		}
		jobs[body[m[2]:m[3]]] = body[m[0]:end]
	}
	return jobs
}

func TestCIRunsWhatThePlanNamesAndTheGateWaitsForIt(t *testing.T) {
	t.Parallel()
	ci := repoFile(t, ".github/workflows/ci.yml")
	jobs := jobBlocks(t, ci)
	require.Contains(t, jobs, planJob)
	require.Contains(t, jobs, gateCheck)

	t.Run("TOOL-084 the jobs of ci.yml are the jobs of the plan, each run by its own key", func(t *testing.T) {
		t.Parallel()
		planned := choose(event(t, "push", `{}`), nil, false, false).Run
		work := slices.DeleteFunc(slices.Collect(maps.Keys(jobs)), func(job string) bool {
			return job == planJob || job == gateCheck
		})
		assert.ElementsMatch(t, slices.Collect(maps.Keys(planned)), work)
		for _, job := range work {
			assert.Contains(t, jobs[job], "    needs: plan\n", job)
			assert.Contains(t, jobs[job], "    if: ${{ fromJSON(needs.plan.outputs.plan).run['"+job+"'] }}\n", job)
			assert.NotContains(t, jobs[job], "continue-on-error", job)
		}
	})

	t.Run("TOOL-084 ci-gate runs always and needs every other job", func(t *testing.T) {
		t.Parallel()
		gate := jobs[gateCheck]
		assert.Contains(t, gate, "    if: ${{ always() }}\n")
		list := regexp.MustCompile(`(?m)^ {6}- ([\w-]+)$`).FindAllStringSubmatch(gate, -1)
		needs := make([]string, len(list))
		for i, m := range list {
			needs[i] = m[1]
		}
		want := slices.DeleteFunc(slices.Collect(maps.Keys(jobs)), func(job string) bool { return job == gateCheck })
		assert.ElementsMatch(t, want, needs)
	})

	t.Run("TOOL-084 an event that starts nothing neither cancels a run nor reports ci-gate", func(t *testing.T) {
		t.Parallel()
		skip := regexp.MustCompile(`(?m)^ {4}if: \$\{\{ !\((.*)\) \}\}$`).FindStringSubmatch(jobs[planJob])
		require.NotNil(t, skip, "the plan job must name the events that start nothing")
		ignored := "(" + skip[1] + ")"
		assert.Contains(t, ci, "-${{ "+ignored+" && github.run_id || 'checks' }}\n", "concurrency group")
		assert.Contains(t, jobs[gateCheck],
			"    name: ${{ "+ignored+" && 'ci-gate-ignored' || github.event_name == 'workflow_dispatch' && 'ci-gate-manual' || "+
				"github.event_name == 'push' && 'ci-gate-push' || '"+gateCheck+"' }}\n")
		assert.Equal(t, 4, strings.Count(ci, skip[1]))
	})

	t.Run("TOOL-151 ci-gate passes without checking only on an ignored event", func(t *testing.T) {
		t.Parallel()
		skip := regexp.MustCompile(`(?m)^ {4}if: \$\{\{ !\((.*)\) \}\}$`).FindStringSubmatch(jobs[planJob])
		require.NotNil(t, skip)
		gate := jobs[gateCheck]
		assert.Contains(t, gate, "      IGNORED_EVENT: ${{ ("+skip[1]+") }}\n")
		assert.NotContains(t, gate, "needs.plan.result", "a skipped plan job must not decide what the gate checks")
		found := regexp.MustCompile(`(?m)^ {6}- if: (.+)$`).FindAllStringSubmatch(gate, -1)
		conditions := make([]string, 0, len(found))
		for _, m := range found {
			conditions = append(conditions, m[1])
		}
		const checks, ignored = "${{ always() && env.IGNORED_EVENT != 'true' }}", "${{ env.IGNORED_EVENT == 'true' }}"
		assert.Equal(t, []string{checks, checks, checks, ignored}, conditions)
		_, steps, cut := strings.Cut(gate, "\n    steps:\n")
		require.True(t, cut)
		assert.Len(t, regexp.MustCompile(`(?m)^ {6}- `).FindAllString(steps, -1), len(conditions), "every step has a condition")
	})

	t.Run("TOOL-184 a new base branch runs the checks again and any other edit starts nothing", func(t *testing.T) {
		t.Parallel()
		var workflow struct {
			On struct {
				PullRequest struct {
					Types []string `yaml:"types"`
				} `yaml:"pull_request"`
			} `yaml:"on"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(ci), &workflow))
		// GitHub sends a change of base branch as edited and nothing else.
		assert.Contains(t, workflow.On.PullRequest.Types, "edited")
		skip := regexp.MustCompile(`(?m)^ {4}if: \$\{\{ !\((.*)\) \}\}$`).FindStringSubmatch(jobs[planJob])
		require.NotNil(t, skip)
		assert.Contains(t, skip[1], " || (github.event.action == 'edited' && !github.event.changes.base)")
	})

	t.Run("TOOL-149 only a pull request run reports the required check", func(t *testing.T) {
		t.Parallel()
		// A push to a branch with an open pull request is at the same commit, and
		// its gate needed no suite.
		assert.Contains(t, jobs[gateCheck], "github.event_name == 'push' && 'ci-gate-push' || '"+gateCheck+"' }}\n")
	})

	t.Run("TOOL-084 every workflow ci.yml calls can be called", func(t *testing.T) {
		t.Parallel()
		all := workflows(t)
		calls := regexp.MustCompile(`uses: \$/\.github/workflows/([\w-]+\.yml)`).FindAllStringSubmatch(ci, -1)
		require.NotEmpty(t, calls)
		for _, call := range calls {
			require.Contains(t, all, call[1])
			assert.Contains(t, all[call[1]], "\n  workflow_call:", call[1])
			// A called workflow sees the caller's name, so its own group would
			// cancel the other calls of the same run.
			assert.NotContains(t, all[call[1]], "\nconcurrency:", call[1])
		}
	})
}

type crashShard struct {
	Name    string `json:"name"`
	Job     int    `json:"job"`
	Seconds int    `json:"seconds"`
	Nightly bool   `json:"nightly"`
}

func TestTheCrashSuiteFitsItsRuns(t *testing.T) {
	t.Parallel()
	var shards []crashShard
	require.NoError(t, json.Unmarshal([]byte(repoFile(t, ".github/crash-shards.json")), &shards))
	require.NotEmpty(t, shards)
	crash := repoFile(t, ".github/workflows/crash.yml")

	t.Run("TOOL-086 no job of a 200 kill run plans more than 12 minutes of tests", func(t *testing.T) {
		t.Parallel()
		lanes := regexp.MustCompile(`(?s)\n {2}workflow_call:.*?\n {6}lanes:.*?default: (\d+)\n`).FindStringSubmatch(crash)
		require.NotNil(t, lanes)
		count, err := strconv.Atoi(lanes[1])
		require.NoError(t, err)

		jobs := make(map[int][]int)
		for _, shard := range shards {
			assert.Positive(t, shard.Seconds, "%s needs its measured seconds", shard.Name)
			jobs[shard.Job] = append(jobs[shard.Job], shard.Seconds)
		}
		for job, seconds := range jobs {
			// As the job runs them: longest first, into the lane that is free.
			slices.SortFunc(seconds, func(a, b int) int { return b - a })
			busy := make([]int, count)
			for _, s := range seconds {
				free := slices.Index(busy, slices.Min(busy))
				busy[free] += s
			}
			// The rest of the 15 minutes is the checkout, the caches and the build.
			assert.LessOrEqual(t, slices.Max(busy), 12*60, "job %d: move a shard to another job", job)
		}
	})

	t.Run("TOOL-086 a run by hand defaults to 1,000 strict kills, every job, one shard at a time", func(t *testing.T) {
		t.Parallel()
		_, manual, found := strings.Cut(crash, "\n  workflow_dispatch:\n")
		require.True(t, found)
		numbers, err := crashJobs("../../../../.github/crash-shards.json", true)
		require.NoError(t, err)
		all, err := json.Marshal(numbers)
		require.NoError(t, err)
		assert.Regexp(t, `(?s)\A\s+inputs:\s+jobs:.*?default: "`+regexp.QuoteMeta(string(all))+
			`"\s+lanes:.*?default: 1\s+kills:.*?default: "1000"\s+strict:.*?default: true\s+nightly:.*?default: true`, manual)
	})

	t.Run("TOOL-086 a shard with no job is refused", func(t *testing.T) {
		t.Parallel()
		file := filepath.Join(t.TempDir(), "shards.json")
		require.NoError(t, os.WriteFile(file, []byte(`[{"name":"lost"}]`), 0o600))
		_, err := crashJobs(file, false)
		require.ErrorContains(t, err, "lost has no job number")
	})
}

func TestTheReleaseFlow(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-088 release-please opens a draft pull request and a published release", func(t *testing.T) {
		t.Parallel()
		var config map[string]any
		require.NoError(t, json.Unmarshal([]byte(repoFile(t, "release-please-config.json")), &config))
		assert.Equal(t, true, config["draft-pull-request"])
		// A draft release creates no tag, so no image would publish.
		assert.Equal(t, false, config["draft"])
	})

	t.Run("TOOL-088 no component name keeps a merged release pull request from its tag", func(t *testing.T) {
		t.Parallel()
		var config map[string]any
		require.NoError(t, json.Unmarshal([]byte(repoFile(t, "release-please-config.json")), &config))
		require.Equal(t, false, config["separate-pull-requests"])
		// The branch of a combined pull request names no component. release-please compares it with
		// the configured one, and on a mismatch it only warns and creates no tag and no release.
		packages, ok := config["packages"].(map[string]any)
		require.True(t, ok)
		root, ok := packages["."].(map[string]any)
		require.True(t, ok)
		assert.NotContains(t, root, "package-name")
		assert.NotContains(t, root, "component")
	})

	t.Run("TOOL-141 every push to master drafts and updates the release pull request", func(t *testing.T) {
		t.Parallel()
		workflow := repoFile(t, ".github/workflows/release-please.yml")
		assert.Contains(t, workflow, "if: ${{ !cancelled() && steps.app-token.outcome == 'success' }}\n")
		assert.Contains(t, workflow, "run: .github/scripts/release-pr.sh\n")
		assert.NotContains(t, workflow, "prs_created", "a push that moves no release note must draft it too")
	})

	t.Run("TOOL-088 the images wait for the gate of the release pull request", func(t *testing.T) {
		t.Parallel()
		jobs := jobBlocks(t, repoFile(t, ".github/workflows/publish-images.yml"))
		assert.Contains(t, jobs["check-ci"], "go run ./cmd/ciplan release-head")
		assert.Contains(t, jobs["check-ci"], "go run ./cmd/ciplan release-gate")
		assert.Contains(t, jobs["check-ci"], `-ref "$head_ref" -repo "$REPO"`)
		assert.Contains(t, jobs["check-ci"], `-tagged "$RUNNER_TEMP/tagged.json" -head "$RUNNER_TEMP/head.json"`)
		for _, image := range []string{"api", "strait-app"} {
			assert.Contains(t, jobs[image], "needs: check-ci", image)
		}
	})

	t.Run("TOOL-155 a manual run is checked too, and only a version tag publishes", func(t *testing.T) {
		t.Parallel()
		jobs := jobBlocks(t, repoFile(t, ".github/workflows/publish-images.yml"))
		assert.NotContains(t, jobs["check-ci"], "if:", "no event may skip the check")
		for _, image := range []string{"api", "strait-app"} {
			assert.Contains(t, jobs[image], "\n    if: ${{ startsWith(github.ref, 'refs/tags/v') }}\n", image)
		}
		// The SBOM diff only reads, so it can neither sign nor request a token.
		assert.NotContains(t, jobs["sbom-diff"], "id-token")
		assert.NotContains(t, jobs["sbom-diff"], "cosign")
	})
}

func TestNothingRunsOnItsOwn(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-089 no workflow runs on a schedule", func(t *testing.T) {
		t.Parallel()
		for name, workflow := range workflows(t) {
			assert.NotRegexp(t, `(?m)^\s*(schedule|- cron):`, workflow, name)
		}
	})

	t.Run("TOOL-089 Renovate is gone", func(t *testing.T) {
		t.Parallel()
		_, err := os.Stat("../../../../renovate.json")
		require.ErrorIs(t, err, os.ErrNotExist)
		for name, workflow := range workflows(t) {
			assert.NotContains(t, strings.ToLower(workflow), "renovate", name)
		}
	})

	t.Run("TOOL-090 only the service-images action names the Postgres and Redis releases", func(t *testing.T) {
		t.Parallel()
		// A release follows the colon; a port, as in redis:6379, has four digits.
		image := regexp.MustCompile(`(?:^|[^\w./@:-])(?:postgres|redis):(?:\d{1,3}(?:[.-]|\b)|latest)`)
		action := repoFile(t, ".github/actions/service-images/action.yml")
		assert.Regexp(t, `POSTGRES: postgres:\d+\.\d+\n`, action)
		assert.Regexp(t, `REDIS: redis:\d+\.\d+\.\d+-alpine\n`, action)
		for name, workflow := range workflows(t) {
			assert.Empty(t, image.FindAllString(workflow, -1), name)
		}
	})
}

func TestReactDoctorKeepsToTheDashboard(t *testing.T) {
	t.Parallel()
	doctor := repoFile(t, ".github/workflows/react-doctor.yml")

	t.Run("TOOL-156 only a change to the dashboard or what it is built from starts it", func(t *testing.T) {
		t.Parallel()
		const paths = `    paths: ["apps/app/**", "packages/**", "doctor.config.ts", "package.json", "bun.lock"]`
		assert.Equal(t, 2, strings.Count(doctor, paths+"\n"), "both the pull request and the push trigger filter paths")
	})

	t.Run("TOOL-168 its root config, manifest and lock file start it", func(t *testing.T) {
		t.Parallel()
		for _, file := range []string{"doctor.config.ts", "package.json", "bun.lock"} {
			assert.FileExists(t, "../../../../"+file)
			assert.Equal(t, 2, strings.Count(doctor, `"`+file+`"`), file)
		}
	})

	t.Run("TOOL-156 it holds no permission its action does not use", func(t *testing.T) {
		t.Parallel()
		granted := regexp.MustCompile(`(?m)^\s+([\w-]+): write\b`).FindAllStringSubmatch(doctor, -1)
		writes := make([]string, 0, len(granted))
		for _, m := range granted {
			writes = append(writes, m[1])
		}
		assert.Empty(t, writes, "the workflow runs PR-controlled code with read-only permissions")
		assert.Contains(t, doctor, "\npermissions:\n  contents: read\n\n")
		assert.Contains(t, doctor, "\n      pull-requests: read\n")
	})
}

func TestFreshnessRunsOnlyByHand(t *testing.T) {
	t.Parallel()
	security := repoFile(t, ".github/workflows/security.yml")

	t.Run("TOOL-148 only a manual run of the security workflow sets the freshness input", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, jobBlocks(t, security)["freshness"], "    if: ${{ inputs.freshness }}\n")
		called, manual, found := strings.Cut(security, "\n  workflow_dispatch:\n")
		require.True(t, found)
		assert.NotContains(t, called, "freshness:", "workflow_call must not declare the input")
		assert.Regexp(t, `\A\s+inputs:\s+freshness:(\s+\w+:.*)*?\s+default: true\n`, manual)
		assert.NotContains(t, repoFile(t, ".github/workflows/ci.yml"), "freshness")
	})
}

func TestTheStaticChecksRunNilaway_TOOL113(t *testing.T) {
	t.Parallel()
	jobs := jobBlocks(t, repoFile(t, ".github/workflows/static.yml"))
	require.Contains(t, jobs, "static")
	// A pinned version over the product code, and a finding fails the job.
	assert.Regexp(t, `"nilaway=cd apps/strait && go run go\.uber\.org/nilaway/cmd/nilaway@v\S+ -include-pkgs=strait -test=false .*\./\.\.\."`, jobs["static"])
	assert.NotContains(t, jobs["static"], "continue-on-error")
}

func TestTheCoverageCheckKeepsThePlanPrivate(t *testing.T) {
	t.Parallel()
	lint := repoFile(t, ".github/workflows/lint.yml")

	t.Run("TOOL-152 only the build and vet job checks the plan out", func(t *testing.T) {
		t.Parallel()
		for name, workflow := range workflows(t) {
			if name != "lint.yml" {
				assert.NotContains(t, workflow, "strait-v2-plan", name)
			}
		}
		jobs := jobBlocks(t, lint)
		assert.NotContains(t, jobs["golangci"], "strait-v2-plan")
		assert.Contains(t, jobs["build"], "go run ./cmd/coveragecheck -redact ")
		assert.NotContains(t, jobs["build"], "setup-js")
		assert.Contains(t, repoFile(t, ".github/workflows/ci.yml"), "V2_PLAN_TOKEN: ${{ github.event_name != 'pull_request' && secrets.V2_PLAN_TOKEN || '' }} # coveragecheck\n")
	})

	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(lint), &workflow))
	var step string
	for _, s := range workflow.Jobs["build"].Steps {
		if strings.Contains(s.Run, "coveragecheck") {
			step = s.Run
		}
	}
	require.NotEmpty(t, step)

	t.Run("TOOL-152 a run without the token warns that nothing was checked", func(t *testing.T) {
		t.Parallel()
		cmd := exec.CommandContext(t.Context(), "bash", "-c", step)
		cmd.Env = append(os.Environ(), "HAS_PLAN_TOKEN=false")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		assert.Contains(t, string(out), "::warning::coveragecheck did not run")
	})
}

// The capacity job runs this ramp, which an idle runner never breaks, so its
// maximum is its length and counts against the release run.
func TestTheQuickRampFitsTheCapacityJob(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-161 the quick validation ramp stops after three minutes", func(t *testing.T) {
		t.Parallel()
		_, rest, found := strings.Cut(repoFile(t, "apps/strait/internal/loadtest/scenarios.go"), "func QuickValidation() Scenario {")
		require.True(t, found)
		ramp, _, found := strings.Cut(rest, "\n}\n")
		require.True(t, found)
		assert.Regexp(t, `StepInterval:\s+5 \* time\.Second,`, ramp)
		assert.Regexp(t, `MaxDuration:\s+3 \* time\.Minute,`, ramp)
		assert.Contains(t, moduleGraph(t).affected([]string{"apps/strait/internal/loadtest/scenarios.go"}), ciplanPkg)
	})
}
